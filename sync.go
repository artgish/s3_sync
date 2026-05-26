package main

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	errorLogFile     = "error.tsv"
	progressInterval = 10 * time.Second
)

type job struct {
	key  string
	size int64
}

type invRecord struct {
	bucket string
	key    string
}

type errRecord struct {
	what   string
	bucket string
	key    string
	err    error
}

type Syncer struct {
	cfg      *Config
	src      *s3.Client
	dst      *s3.Client
	uploader *transfermanager.Client
	logger   *slog.Logger

	jobs chan job
	inv  chan invRecord
	errs chan errRecord

	listed  atomic.Int64
	success atomic.Int64
	failed  atomic.Int64
}

func NewSyncer(cfg *Config, src, dst *s3.Client, logger *slog.Logger) *Syncer {
	return &Syncer{
		cfg:      cfg,
		src:      src,
		dst:      dst,
		uploader: transfermanager.New(dst),
		logger:   logger,
		jobs:     make(chan job, cfg.Workers*4),
		inv:      make(chan invRecord, cfg.Workers*2),
		errs:     make(chan errRecord, cfg.Workers*2),
	}
}

func (s *Syncer) Run(ctx context.Context) error {
	invFile, err := os.OpenFile(s.cfg.InventoryFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open inventory file: %w", err)
	}
	defer invFile.Close()
	invWriter := csv.NewWriter(invFile)

	errFile, err := os.OpenFile(errorLogFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open error log file: %w", err)
	}
	defer errFile.Close()
	errWriter := csv.NewWriter(errFile)
	errWriter.Comma = '\t'

	progressCtx, stopProgress := context.WithCancel(ctx)
	defer stopProgress()
	progressDone := make(chan struct{})
	go s.runProgress(progressCtx, progressDone)

	var writersWG sync.WaitGroup
	writersWG.Add(2)
	go s.runInventoryWriter(invWriter, &writersWG)
	go s.runErrorWriter(errWriter, &writersWG)

	var workersWG sync.WaitGroup
	for i := 0; i < s.cfg.Workers; i++ {
		workersWG.Add(1)
		go s.runWorker(ctx, &workersWG)
	}

	listErr := s.runLister(ctx)
	close(s.jobs)
	workersWG.Wait()
	close(s.inv)
	close(s.errs)
	writersWG.Wait()

	stopProgress()
	<-progressDone

	s.logStats("final")

	if listErr != nil {
		return listErr
	}
	if s.failed.Load() > 0 {
		return fmt.Errorf("%d object(s) failed; see %s", s.failed.Load(), errorLogFile)
	}
	return nil
}

func (s *Syncer) runLister(ctx context.Context) error {
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(s.cfg.Source.Bucket),
	}
	if s.cfg.Source.Prefix != "" {
		input.Prefix = aws.String(s.cfg.Source.Prefix)
	}
	if s.cfg.Source.ContinuationToken != "" {
		input.ContinuationToken = aws.String(s.cfg.Source.ContinuationToken)
		s.logger.Info("resuming list from continuation_token",
			"continuation_token", s.cfg.Source.ContinuationToken,
		)
	}
	paginator := s3.NewListObjectsV2Paginator(s.src, input)
	var currentToken string
	for paginator.HasMorePages() {
		currentToken = aws.ToString(input.ContinuationToken)
		page, err := paginator.NextPage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				s.recordInterrupted(currentToken)
				return err
			}
			s.errs <- errRecord{
				what:   "list",
				bucket: s.cfg.Source.Bucket,
				key:    fmt.Sprintf("continuation_token=%s", currentToken),
				err:    err,
			}
			s.failed.Add(1)
			return fmt.Errorf("list source objects (continuation_token=%q): %w", currentToken, err)
		}
		input.ContinuationToken = page.NextContinuationToken
		for _, obj := range page.Contents {
			s.listed.Add(1)
			select {
			case <-ctx.Done():
				s.recordInterrupted(currentToken)
				return ctx.Err()
			case s.jobs <- job{key: aws.ToString(obj.Key), size: aws.ToInt64(obj.Size)}:
			}
		}
	}
	return nil
}

func (s *Syncer) recordInterrupted(token string) {
	s.logger.Warn("listing interrupted — record continuation token to resume",
		"bucket", s.cfg.Source.Bucket,
		"continuation_token", token,
	)
	s.errs <- errRecord{
		what:   "interrupted",
		bucket: s.cfg.Source.Bucket,
		key:    fmt.Sprintf("continuation_token=%s", token),
		err:    fmt.Errorf("sync interrupted by signal"),
	}
}

func (s *Syncer) runWorker(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	for j := range s.jobs {
		if ctx.Err() != nil {
			return
		}
		s.copyOne(ctx, j)
	}
}

func (s *Syncer) destKey(srcKey string) string {
	srcPrefix := s.cfg.Source.Prefix
	dstPrefix := s.cfg.Destination.Prefix
	if dstPrefix == "" {
		return srcKey
	}
	if srcPrefix != "" && strings.HasPrefix(srcKey, srcPrefix) {
		return dstPrefix + strings.TrimPrefix(srcKey, srcPrefix)
	}
	return dstPrefix + srcKey
}

func (s *Syncer) copyOne(ctx context.Context, j job) {
	dstKey := s.destKey(j.key)

	getOut, err := s.src.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.cfg.Source.Bucket),
		Key:    aws.String(j.key),
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		s.recordFailure("get", s.cfg.Source.Bucket, j.key, err)
		return
	}
	defer getOut.Body.Close()

	putInput := &transfermanager.UploadObjectInput{
		Bucket: aws.String(s.cfg.Destination.Bucket),
		Key:    aws.String(dstKey),
		Body:   getOut.Body,
	}
	if s.cfg.Destination.StorageClass != "" {
		putInput.StorageClass = tmtypes.StorageClass(s.cfg.Destination.StorageClass)
	}
	if ct := aws.ToString(getOut.ContentType); ct != "" {
		putInput.ContentType = aws.String(ct)
	}

	if _, err := s.uploader.UploadObject(ctx, putInput); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		s.recordFailure("put", s.cfg.Destination.Bucket, dstKey, err)
		return
	}

	s.success.Add(1)
	s.inv <- invRecord{bucket: s.cfg.Destination.Bucket, key: dstKey}
}

func (s *Syncer) recordFailure(what, bucket, key string, err error) {
	s.failed.Add(1)
	s.errs <- errRecord{what: what, bucket: bucket, key: key, err: err}
}

func (s *Syncer) runInventoryWriter(w *csv.Writer, wg *sync.WaitGroup) {
	defer wg.Done()
	defer w.Flush()
	for rec := range s.inv {
		if err := w.Write([]string{rec.bucket, rec.key}); err != nil {
			s.logger.Error("inventory write failed", "err", err, "bucket", rec.bucket, "key", rec.key)
			continue
		}
		w.Flush()
	}
}

func (s *Syncer) runErrorWriter(w *csv.Writer, wg *sync.WaitGroup) {
	defer wg.Done()
	defer w.Flush()
	for rec := range s.errs {
		row := []string{
			rec.what,
			fmt.Sprintf("%s,%s", rec.bucket, rec.key),
			rec.err.Error(),
		}
		if err := w.Write(row); err != nil {
			s.logger.Error("error-log write failed", "err", err, "what", rec.what)
			continue
		}
		w.Flush()
	}
}

func (s *Syncer) runProgress(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(progressInterval)
	defer ticker.Stop()

	var lastDone int64
	lastTick := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			doneNow := s.success.Load() + s.failed.Load()
			elapsed := now.Sub(lastTick).Seconds()
			speed := float64(doneNow-lastDone) / elapsed
			s.logger.Info("progress",
				"listed", s.listed.Load(),
				"success", s.success.Load(),
				"failed", s.failed.Load(),
				"speed_obj_per_sec", fmt.Sprintf("%.1f", speed),
			)
			lastDone = doneNow
			lastTick = now
		}
	}
}

func (s *Syncer) logStats(tag string) {
	s.logger.Info(tag,
		"listed", s.listed.Load(),
		"success", s.success.Load(),
		"failed", s.failed.Load(),
	)
}
