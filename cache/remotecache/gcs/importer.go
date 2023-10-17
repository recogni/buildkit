package gcs

import (
	"cloud.google.com/go/storage"
	"context"
	"encoding/json"
	"fmt"
	"github.com/containerd/containerd/content"
	"github.com/moby/buildkit/cache/remotecache"
	v1 "github.com/moby/buildkit/cache/remotecache/v1"
	"github.com/moby/buildkit/session"
	"github.com/moby/buildkit/solver"
	"github.com/moby/buildkit/util/contentutil"
	"github.com/moby/buildkit/util/progress"
	"github.com/moby/buildkit/worker"
	ocispecs "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/pkg/errors"
	"golang.org/x/sync/errgroup"
)

type gcsProvider struct {
	content.Provider

	client *storage.Client
	desc   ocispecs.Descriptor
}

type importer struct {
	storageClient *storage.Client
	config        *Config
}

func (importer *importer) makeDescriptorProviderPair(
	layer v1.CacheLayer,
	client *gcsClient,
) (*v1.DescriptorProviderPair, error) {
	if layer.Annotations == nil {
		return nil, errors.Errorf("cache layer with missing annotations")
	}

	if layer.Annotations.DiffID == "" {
		return nil, errors.Errorf("cache layer with missing diffid")
	}

	annotations := map[string]string{}
	annotations[AnnotationUncompressed] = layer.Annotations.DiffID.String()

	if !layer.Annotations.CreatedAt.IsZero() {
		createdAtString, err := layer.Annotations.CreatedAt.MarshalText()
		if err != nil {
			return nil, err
		}
		annotations[AnnotationCreatedAt] = string(createdAtString)
	}

	fetcher := gcsFetcher{
		gcsClient: client,
	}

	desc := ocispecs.Descriptor{
		MediaType:   layer.Annotations.MediaType,
		Digest:      layer.Blob,
		Size:        layer.Annotations.Size,
		Annotations: annotations,
	}

	provider := contentutil.FromFetcher(fetcher)
	return &v1.DescriptorProviderPair{
		Descriptor: desc,
		Provider: &gcsProvider{
			Provider: provider,
			client:   importer.storageClient,
			desc:     desc,
		},
	}, nil
}

func (importer *importer) cacheChainsFromCacheConfig(
	ctx context.Context,
	client *gcsClient,
	cacheConfig v1.CacheConfig,
	cacheRef string,
) (*v1.CacheChains, error) {
	allLayers := v1.DescriptorProvider{}
	for _, layer := range cacheConfig.Layers {
		descriptorProviderPair, err := importer.makeDescriptorProviderPair(layer, client)
		if err != nil {
			return nil, err
		}

		allLayers[layer.Blob] = *descriptorProviderPair
	}

	cc := v1.NewCacheChains()
	if err := v1.ParseConfig(cacheConfig, allLayers, cc); err != nil {
		return nil, err
	}

	message := fmt.Sprintf("found %d layers in cache ref: %s", len(allLayers), cacheRef)
	_ = progress.OneOff(ctx, message)(nil)

	return cc, nil
}

func (importer *importer) loadManifest(
	ctx context.Context,
	client gcsClient,
	name string,
) (*v1.CacheChains, error) {
	manifestKey := client.manifestKey(name)
	manifestBytes, err := client.readBlob(ctx, manifestKey)

	if err != nil {
		return nil, errors.Wrapf(err, "failed to retrieve cache manifest %s", name)
	}

	if manifestBytes == nil {
		return nil, nil
	}

	var manifest v1.CacheConfig
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal cache manifest %s", name)
	}

	cc, err := importer.cacheChainsFromCacheConfig(ctx, &client, manifest, name)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to load cache manifest %s", name)
	}

	return cc, nil
}

func (importer *importer) Resolve(ctx context.Context, _ ocispecs.Descriptor, id string, worker worker.Worker) (solver.CacheManager, error) {
	eg, ctx := errgroup.WithContext(ctx)
	cacheChains := make([]*v1.CacheChains, len(importer.config.Refs))
	gcsClient := gcsClient{
		storageClient: importer.storageClient,
		bucket:        importer.config.Bucket,
		prefix:        importer.config.Prefix,
	}

	for i, cacheRef := range importer.config.Refs {
		eg.Go(func() error {
			cc, err := importer.loadManifest(ctx, gcsClient, cacheRef)
			if err != nil {
				return err
			}

			cacheChains[i] = cc
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	cacheManagers := make([]solver.CacheManager, 0, len(cacheChains))

	for _, cc := range cacheChains {
		if cc == nil {
			continue
		}

		keysStorage, resultStorage, err := v1.NewCacheKeyStorage(cc, worker)
		if err != nil {
			return nil, err
		}

		cacheManagers = append(cacheManagers, solver.NewCacheManager(ctx, id, keysStorage, resultStorage))
	}

	return solver.NewCombinedCacheManager(cacheManagers, nil), nil
}

func ResolveCacheImporterFunc() remotecache.ResolveCacheImporterFunc {
	return func(ctx context.Context, _ session.Group, attrs map[string]string) (remotecache.Importer, ocispecs.Descriptor, error) {
		config, err := getConfig(attrs)
		if err != nil {
			return nil, ocispecs.Descriptor{}, err
		}

		storageClient, err := storage.NewClient(ctx)
		if err != nil {
			err = errors.Wrapf(err, "unable to initialize GCS client")
			return nil, ocispecs.Descriptor{}, err
		}

		return &importer{storageClient: storageClient, config: config}, ocispecs.Descriptor{}, nil
	}
}
