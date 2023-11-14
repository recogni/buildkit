package gcs

import (
	"cloud.google.com/go/storage"
	"context"
	"encoding/json"
	"fmt"
	"github.com/containerd/containerd/content"
	"github.com/docker/go-units"
	"github.com/moby/buildkit/cache/remotecache"
	v1 "github.com/moby/buildkit/cache/remotecache/v1"
	"github.com/moby/buildkit/session"
	"github.com/moby/buildkit/solver"
	"github.com/moby/buildkit/util/compression"
	"github.com/moby/buildkit/util/progress"
	"github.com/opencontainers/go-digest"
	"github.com/pkg/errors"
	"golang.org/x/sync/errgroup"
	"sync"
	"time"
)

type exporter struct {
	solver.CacheExporterTarget
	storageClient *storage.Client
	chains        *v1.CacheChains
	config        *Config
}

func (exporter *exporter) Config() remotecache.Config {
	comp := compression.New(compression.Uncompressed).SetForce(true)

	return remotecache.Config{
		Compression: comp,
	}
}

func (*exporter) Name() string {
	return "exporting cache to Google Cloud Storage"
}

func (exporter *exporter) Finalize(ctx context.Context) (map[string]string, error) {
	cacheConfig, descs, err := exporter.chains.Marshal(ctx)
	if err != nil {
		return nil, err
	}

	gcsClient := gcsClient{
		storageClient: exporter.storageClient,
		bucket:        exporter.config.Bucket,
		prefix:        exporter.config.Prefix,
	}

	var layersMutex sync.Mutex
	var eg errgroup.Group
	semaphore := make(chan struct{}, exporter.config.Concurrency)

	progressMessage := fmt.Sprintf("writing %d cache layers", len(cacheConfig.Layers))
	allLayersDone := progress.OneOff(ctx, progressMessage)

	for i, cacheLayer := range cacheConfig.Layers {
		digestPair, ok := descs[cacheLayer.Blob]
		if !ok {
			return nil, errors.Errorf("missing blob %s", cacheLayer.Blob)
		}
		if digestPair.Descriptor.Annotations == nil {
			return nil, errors.Errorf("invalid descriptor without annotations")
		}

		v, ok := digestPair.Descriptor.Annotations[AnnotationUncompressed]
		if !ok {
			return nil, errors.Errorf("invalid descriptor without uncompressed annotation")
		}

		diffID, err := digest.Parse(v)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to parse uncompressed annotation")
		}

		cacheLayer := cacheLayer
		i := i

		eg.Go(func() error {
			// Limit concurrency
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			annotations, err := exporter.pushLayer(ctx, gcsClient, digestPair, cacheLayer, diffID)

			if err != nil {
				return err
			}

			layersMutex.Lock()
			defer layersMutex.Unlock()
			cacheConfig.Layers[i].Annotations = annotations

			return nil
		})
	}

	err = eg.Wait()
	if err != nil {
		return nil, err
	}

	_ = allLayersDone(nil)

	cacheConfigJson, err := json.Marshal(cacheConfig)
	if err != nil {
		return nil, err
	}

	for _, cacheRef := range exporter.config.Refs {
		if err := gcsClient.writeBlob(ctx, gcsClient.manifestKey(cacheRef), cacheConfigJson); err != nil {
			return nil, errors.Wrapf(err, "error writing manifest: %s", cacheRef)
		}
	}

	return nil, nil
}

func (exporter *exporter) pushLayer(
	ctx context.Context,
	gcsClient gcsClient,
	digestPair v1.DescriptorProviderPair,
	cacheLayer v1.CacheLayer,
	diffID digest.Digest,
) (*v1.LayerAnnotations, error) {
	key := gcsClient.blobKey(digestPair.Descriptor.Digest)
	exists, err := gcsClient.checkBlobExists(ctx, key)

	if err != nil {
		return nil, errors.Wrapf(err, "failed to check file presence in cache")
	}

	if !*exists {
		blobReaderAt, err := digestPair.Provider.ReaderAt(ctx, digestPair.Descriptor)
		if err != nil {
			return nil, errors.Wrap(err, "error while retrieving layer data")
		}

		humanSize := units.HumanSize(float64(blobReaderAt.Size()))
		progressMessage := fmt.Sprintf("writing layer %s (%s)", cacheLayer.Blob, humanSize)
		layerDone := progress.OneOff(ctx, progressMessage)

		// Note that this might still skip write when writes for the same digests
		// are concurrent
		if err := gcsClient.writeFromReader(ctx, key, content.NewReader(blobReaderAt)); err != nil {
			return nil, layerDone(errors.Wrap(err, "error writing layer blob"))
		}

		_ = layerDone(nil)
	} else {
		_ = progress.OneOff(ctx, fmt.Sprintf("layer already exists %s", cacheLayer.Blob))(nil)
	}

	layerAnnotations := &v1.LayerAnnotations{
		DiffID:    diffID,
		Size:      digestPair.Descriptor.Size,
		MediaType: digestPair.Descriptor.MediaType,
	}

	if annotationValue, ok := digestPair.Descriptor.Annotations[AnnotationCreatedAt]; ok {
		var t time.Time

		if err := (&t).UnmarshalText([]byte(annotationValue)); err != nil {
			return nil, errors.Wrapf(err, "failed to parse CreatedAt annotation")
		}

		layerAnnotations.CreatedAt = t.UTC()
	}

	return layerAnnotations, nil
}

func ResolveCacheExporterFunc() remotecache.ResolveCacheExporterFunc {
	return func(ctx context.Context, g session.Group, attrs map[string]string) (remotecache.Exporter, error) {
		config, err := getConfig(attrs)
		if err != nil {
			return nil, err
		}

		storageClient, err := storage.NewClient(ctx)
		if err != nil {
			err = errors.Wrapf(err, "unable to initialize GCS client")
			return nil, err
		}

		cc := v1.NewCacheChains()
		return &exporter{
			CacheExporterTarget: cc,
			chains:              cc,
			config:              config,
			storageClient:       storageClient,
		}, nil
	}
}
