package gcs

import (
	"cloud.google.com/go/storage"
	"context"
	"github.com/opencontainers/go-digest"
	ocispecs "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/pkg/errors"
	"google.golang.org/api/googleapi"
	"io"
)

type gcsFetcher struct {
	gcsClient *gcsClient
}

func (gcsFetcher gcsFetcher) Fetch(ctx context.Context, desc ocispecs.Descriptor) (io.ReadCloser, error) {
	key := gcsFetcher.gcsClient.blobKey(desc.Digest)

	bucket := gcsFetcher.gcsClient.storageClient.Bucket(gcsFetcher.gcsClient.bucket)
	object := bucket.Object(key)

	reader, err := object.NewReader(ctx)
	if err != nil {
		return nil, err
	}

	return reader, nil
}

type gcsClient struct {
	storageClient *storage.Client
	bucket        string
	prefix        string
}

func (gcsClient *gcsClient) readBlob(ctx context.Context, key string) ([]byte, error) {
	exists, err := gcsClient.checkBlobExists(ctx, key)
	if err != nil {
		return nil, err
	}

	if !*exists {
		return nil, nil
	}

	bucket := gcsClient.storageClient.Bucket(gcsClient.bucket)
	object := bucket.Object(key)

	reader, err := object.NewReader(ctx)
	if err != nil {
		return nil, err
	}

	defer func(reader *storage.Reader) {
		_ = reader.Close()
	}(reader)

	return io.ReadAll(reader)
}

func isPreconditionError(e error) bool {
	var googleError *googleapi.Error

	if ok := errors.As(e, &googleError); ok {
		return googleError.Code == 412
	}

	return false
}

func (gcsClient *gcsClient) writeBlob(ctx context.Context, key string, value []byte) error {
	bucket := gcsClient.storageClient.Bucket(gcsClient.bucket)
	object := bucket.Object(key)

	// Write data to object, handle concurrency: if object already exists
	// when we start writing, just return success
	wc := object.If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)

	_, err := wc.Write(value)
	if err != nil {
		// If the object already exists, just return success
		if isPreconditionError(err) {
			return nil
		}

		return err
	}

	err = wc.Close()
	if err != nil {
		if isPreconditionError(err) {
			return nil
		}

		return err
	}

	return nil
}

func (gcsClient *gcsClient) writeFromReader(ctx context.Context, key string, reader io.Reader) error {
	bucket := gcsClient.storageClient.Bucket(gcsClient.bucket)
	object := bucket.Object(key)
	wc := object.If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)

	_, err := io.Copy(wc, reader)
	if err != nil {
		if isPreconditionError(err) {
			return nil
		}

		return err
	}

	err = wc.Close()
	if err != nil {
		if isPreconditionError(err) {
			return nil
		}

		return err
	}

	return nil
}

func (gcsClient *gcsClient) checkBlobExists(ctx context.Context, key string) (*bool, error) {
	bucket := gcsClient.storageClient.Bucket(gcsClient.bucket)
	obj := bucket.Object(key)
	_, err := obj.Attrs(ctx)
	var result bool

	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			result = false
			return &result, nil
		}

		return nil, err
	}

	result = true
	return &result, nil
}

func (gcsClient *gcsClient) manifestKey(name string) string {
	return gcsClient.prefix + ManifestPrefix + name
}

func (gcsClient *gcsClient) blobKey(digest digest.Digest) string {
	return gcsClient.prefix + BlobPrefix + digest.String()
}
