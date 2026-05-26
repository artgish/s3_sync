# s3_sync

A Go CLI that syncs objects between two S3 buckets (or S3-compatible
endpoints), driven by a single YAML config. Source and destination each
have their own credentials, region, and endpoint — so cross-account,
cross-region, and cross-provider (e.g. MinIO → AWS) copies all work.

## Build

```bash
go build -o s3_sync .
```

## Run

```bash
./s3_sync -config config.yaml
```

`-config` is the only flag. Everything else is read from the YAML.

## Config schema

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `inventory_file` | no | `<src>_<dst>.csv` | CSV with `bucket,key` per successfully copied object. Reusable for batch retrieval. |
| `workers` | no | `runtime.NumCPU() * 4` | Number of parallel copy workers. Set to `0` to use the default. |
| `source.bucket` | **yes** | — | Source bucket name. |
| `source.region` | **yes** | — | AWS region of the source bucket. |
| `source.prefix` | no | `""` | Only list keys with this prefix. |
| `source.endpoint` | no | AWS default | S3 API endpoint URL (for S3-compatible providers). |
| `source.continuation_token` | no | `""` | Resume listing from this token (recorded in `error.tsv` on interrupt or list failure). Empty means start from the beginning. |
| `source.auth.type` | no | default chain | `assume_role` \| `profile` \| `file`, or omit to use the AWS default credential chain. |
| `source.auth.target` | when type set | — | Role ARN, profile name, or path to a credentials file. |
| `destination.bucket` | **yes** | — | Destination bucket name. |
| `destination.region` | **yes** | — | AWS region of the destination bucket. |
| `destination.prefix` | no | `""` | Prepended to each key on write (replaces `source.prefix` when set). |
| `destination.endpoint` | no | AWS default | S3 API endpoint URL. |
| `destination.storage_class` | no | bucket default | One of `STANDARD`, `REDUCED_REDUNDANCY`, `STANDARD_IA`, `ONEZONE_IA`, `INTELLIGENT_TIERING`, `GLACIER`, `DEEP_ARCHIVE`, `OUTPOSTS`, `GLACIER_IR`. Validated at startup. |
| `destination.auth.type` | no | default chain | Same options as `source.auth.type`. |
| `destination.auth.target` | when type set | — | Same meaning as `source.auth.target`. |

## Config examples

### 1. Minimal — same account, default credentials on both sides

Uses whatever the AWS default credential chain finds (env vars, the
profile pointed to by `AWS_PROFILE`, or an attached EC2/EKS role).

```yaml
source:
  bucket: my-app-prod
  region: us-east-1
destination:
  bucket: my-app-prod-backup
  region: us-east-1
```

### 2. Cross-account — assume a role to read, named profile to write

Reads from an account you only have role access to, writes to a bucket
where your local AWS profile has direct credentials.

```yaml
inventory_file: prod_to_backup.csv
workers: 32
source:
  bucket: customer-data-prod
  region: us-west-2
  prefix: 2026/
  auth:
    type: assume_role
    target: arn:aws:iam::111122223333:role/S3ReadOnly
destination:
  bucket: customer-data-archive
  region: us-east-1
  prefix: imported/2026/
  storage_class: GLACIER_IR
  auth:
    type: profile
    target: backup-account
```

### 3. Cross-provider — MinIO source → AWS S3 destination

S3-compatible source (MinIO). When `endpoint` is set, the client uses
path-style addressing automatically.

```yaml
source:
  bucket: raw-uploads
  region: us-east-1
  endpoint: https://minio.internal.example.com
  auth:
    type: file
    target: /etc/s3_sync/minio.creds
destination:
  bucket: raw-uploads-archive
  region: eu-west-1
  storage_class: DEEP_ARCHIVE
  auth:
    type: profile
    target: aws-archive
```

The credentials file pointed to by `file.target` follows the standard
AWS shared-credentials format and the `default` profile inside it is
read.

### 4. Re-keying objects — strip a source prefix, add a destination prefix

Keys like `raw/2026/01/foo.bin` in source become `cold/2026/01/foo.bin`
in destination.

```yaml
source:
  bucket: hot-tier
  region: us-east-1
  prefix: raw/
destination:
  bucket: cold-tier
  region: us-east-1
  prefix: cold/
  storage_class: DEEP_ARCHIVE
```

### 5. Two-account assume-role on both sides

```yaml
workers: 64
source:
  bucket: tenant-a-data
  region: us-east-1
  auth:
    type: assume_role
    target: arn:aws:iam::111111111111:role/CrossAccountReader
destination:
  bucket: warehouse-ingest
  region: us-east-1
  auth:
    type: assume_role
    target: arn:aws:iam::222222222222:role/CrossAccountWriter
```

Each `assume_role` call uses the AWS default chain on the local host
to get base credentials, then performs STS `AssumeRole` independently
for source and destination.

## How it works

```
[lister goroutine] --jobs--> [N worker goroutines] --inv--> [inventory writer]
                                                  \-errs--> [error writer]
                                          + [progress ticker every 10s]
```

- **1 lister** paginates `ListObjectsV2` on the source.
- **N workers** stream each object via `GetObject` and upload it with
  the AWS SDK's multipart-aware uploader, optionally setting a storage
  class.
- **1 inventory writer** appends `bucket,key` rows to the CSV (flushed
  per row, no header).
- **1 error writer** appends TSV rows to `error.tsv` (flushed per row,
  no header). 3 columns: `WhatFailed \t Bucket,Key \t Error`. For list
  failures and signal-driven interrupts the second column is
  `<bucket>,continuation_token=<token>` (with `WhatFailed=list` for a
  real list error, `WhatFailed=interrupted` for SIGINT/SIGTERM),
  letting you resume manually. The recorded token is the one used to
  fetch the page you were in the middle of, so resuming re-lists that
  page; `PutObject` is idempotent on key so already-copied objects are
  simply rewritten.
- **Progress** is logged every 10 seconds: `listed`, `success`,
  `failed`, `speed_obj_per_sec`.

Channel buffer sizes: `jobs = workers * 4`, `inv = workers * 2`,
`errs = workers * 2`.

## Output files

| File | Format | When | Schema |
| --- | --- | --- | --- |
| `inventory_file` (default `<src>_<dst>.csv`) | CSV | per success | `bucket,key` |
| `error.tsv` | TSV | per failure | `WhatFailed`, `Bucket,Key`, `Error` |

Both files are opened in **append mode** (`O_APPEND | O_CREATE`). This
preserves the continuation token written by a previous interrupted run
so resume works. Delete the files manually (`rm error.tsv
inventory_file.csv`) before a fresh run if you want clean output.

## Graceful shutdown

`SIGINT` and `SIGTERM` cancel the root context. The lister stops
paginating, in-flight `GetObject` / `Upload` calls return
`context.Canceled` and are **not** recorded as failures, workers
finish draining the `jobs` channel, both writers flush and close.
Process exits with **130** on signal-driven shutdown.

Before returning, the lister writes a single row to `error.tsv`:

```
interrupted    <bucket>,continuation_token=<token>    sync interrupted by signal
```

and logs the same token at WARN level.

## Resuming after an interrupt

Copy the `<token>` value into `source.continuation_token` in your
config and re-run; listing picks up at the page that was in flight at
shutdown time. `PutObject` is idempotent on key, so any object that
already made it through gets simply rewritten.

```yaml
source:
  bucket: my-bucket
  region: us-east-1
  continuation_token: "1ueGcxLPRx1Tr/XYZ..."   # from error.tsv
```

An empty token means the interrupt landed on the very first page —
resume by re-running with the same config (no token edit needed).

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Sync completed, no failures |
| `1` | Config invalid, AWS client setup failed, or one or more object/list failures |
| `2` | Missing required `-config` flag |
| `130` | Interrupted via SIGINT/SIGTERM (partial output flushed) |
