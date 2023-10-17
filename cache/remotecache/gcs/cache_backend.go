package gcs

import (
	"fmt"
	"github.com/pkg/errors"
	"strconv"
	"strings"
)

const (
	AnnotationUncompressed = "containerd.io/uncompressed"
	AnnotationCreatedAt    = "buildkit/createdat"

	ConfigBucket      = "bucket"
	ConfigRefs        = "refs"
	ConfigPrefix      = "prefix"
	ConfigConcurrency = "concurrency"

	DefaultPrefix  = "docker/"
	ManifestPrefix = "manifests/"
	BlobPrefix     = "blobs/"
)

type Config struct {
	Bucket      string
	Prefix      string
	Concurrency uint32
	Refs        []string
}

func getConfig(attrs map[string]string) (*Config, error) {
	if _, ok := attrs[ConfigBucket]; !ok {
		return nil, fmt.Errorf("missing required attribute: bucket")
	}

	if _, ok := attrs[ConfigRefs]; !ok {
		return nil, fmt.Errorf("missing required attribute: refs")
	}

	refs := strings.Split(attrs[ConfigRefs], ";")

	config := &Config{
		Bucket: attrs[ConfigBucket],
		Refs:   refs,
	}

	if value, ok := attrs[ConfigPrefix]; !ok {
		config.Prefix = DefaultPrefix
	} else {
		config.Prefix = value
	}

	if value, ok := attrs[ConfigConcurrency]; !ok {
		config.Concurrency = 16
	} else {
		parsed, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return nil, errors.Wrapf(err, "invalid concurrency value: %s", value)
		}

		config.Concurrency = uint32(parsed)
	}

	return config, nil
}
