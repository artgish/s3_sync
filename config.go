package main

import (
	"errors"
	"fmt"
	"os"
	"runtime"

	"gopkg.in/yaml.v3"
)

type AuthType string

const (
	AuthAssumeRole AuthType = "assume_role"
	AuthProfile    AuthType = "profile"
	AuthFile       AuthType = "file"
)

var validStorageClasses = map[string]struct{}{
	"STANDARD":            {},
	"REDUCED_REDUNDANCY":  {},
	"STANDARD_IA":         {},
	"ONEZONE_IA":          {},
	"INTELLIGENT_TIERING": {},
	"GLACIER":             {},
	"DEEP_ARCHIVE":        {},
	"OUTPOSTS":            {},
	"GLACIER_IR":          {},
}

type Auth struct {
	Type   AuthType `yaml:"type"`
	Target string   `yaml:"target"`
}

type Source struct {
	Bucket            string `yaml:"bucket"`
	Region            string `yaml:"region"`
	Prefix            string `yaml:"prefix"`
	Endpoint          string `yaml:"endpoint"`
	ContinuationToken string `yaml:"continuation_token"`
	Auth              Auth   `yaml:"auth"`
}

type Destination struct {
	Bucket       string `yaml:"bucket"`
	Region       string `yaml:"region"`
	Prefix       string `yaml:"prefix"`
	Endpoint     string `yaml:"endpoint"`
	StorageClass string `yaml:"storage_class"`
	Auth         Auth   `yaml:"auth"`
}

type Config struct {
	InventoryFile string      `yaml:"inventory_file"`
	Workers       int         `yaml:"workers"`
	Source        Source      `yaml:"source"`
	Destination   Destination `yaml:"destination"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	c.applyDefaults()
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.InventoryFile == "" {
		c.InventoryFile = fmt.Sprintf("%s_%s.csv", c.Source.Bucket, c.Destination.Bucket)
	}
	if c.Workers <= 0 {
		c.Workers = runtime.NumCPU() * 4
	}
}

func (c *Config) validate() error {
	if c.Source.Bucket == "" {
		return errors.New("source.bucket is required")
	}
	if c.Source.Region == "" {
		return errors.New("source.region is required")
	}
	if c.Destination.Bucket == "" {
		return errors.New("destination.bucket is required")
	}
	if c.Destination.Region == "" {
		return errors.New("destination.region is required")
	}
	if err := validateAuth("source", c.Source.Auth); err != nil {
		return err
	}
	if err := validateAuth("destination", c.Destination.Auth); err != nil {
		return err
	}
	if sc := c.Destination.StorageClass; sc != "" {
		if _, ok := validStorageClasses[sc]; !ok {
			return fmt.Errorf("destination.storage_class %q is invalid (allowed: STANDARD, REDUCED_REDUNDANCY, STANDARD_IA, ONEZONE_IA, INTELLIGENT_TIERING, GLACIER, DEEP_ARCHIVE, OUTPOSTS, GLACIER_IR)", sc)
		}
	}
	return nil
}

func validateAuth(name string, a Auth) error {
	switch a.Type {
	case AuthAssumeRole, AuthProfile, AuthFile:
		if a.Target == "" {
			return fmt.Errorf("%s.auth.target is required for type %s", name, a.Type)
		}
		return nil
	case "":
		return nil
	default:
		return fmt.Errorf("%s.auth.type %q is invalid (allowed: assume_role, profile, file)", name, a.Type)
	}
}
