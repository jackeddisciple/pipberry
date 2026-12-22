package s3

import (
	"bytes"
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// The log never uploads in parts. These calls let the provider lab record
// how conditions, ETags and versions behave on a provider.

// CreateUpload starts a multipart upload of key and returns its ID.
func (s *Store) CreateUpload(ctx context.Context, key string) (string, store.Result) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)}, noRetries)
	if err != nil {
		return "", classify(err)
	}
	return aws.ToString(out.UploadId), store.Result{Outcome: store.OK, Status: 200}
}

// UploadPart sends part n, counted from 1. The result has the part's ETag.
func (s *Store) UploadPart(ctx context.Context, key, upload string, n int, body []byte) store.Result {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key), UploadId: aws.String(upload), PartNumber: aws.Int32(int32(n)),
		Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
	}, noRetries)
	if err != nil {
		return classify(err)
	}
	return store.Result{Outcome: store.OK, Status: 200, ETag: aws.ToString(out.ETag)}
}

// CompleteUpload assembles the parts, whose ETags are in order, if the key
// is still absent.
func (s *Store) CompleteUpload(ctx context.Context, key, upload string, etags []string) store.Result {
	parts := make([]types.CompletedPart, len(etags))
	for i, e := range etags {
		parts[i] = types.CompletedPart{ETag: aws.String(e), PartNumber: aws.Int32(int32(i + 1))}
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key), UploadId: aws.String(upload),
		IfNoneMatch: aws.String("*"), MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}, noRetries)
	if err != nil {
		return classify(err)
	}
	return store.Result{Outcome: store.OK, Status: 200, ETag: aws.ToString(out.ETag)}
}

// AbortUpload drops an upload and its parts. One that is already gone is OK.
func (s *Store) AbortUpload(ctx context.Context, key, upload string) store.Result {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key), UploadId: aws.String(upload)}, noRetries)
	if err != nil {
		if r := classify(err); r.Outcome != store.NotFound {
			return r
		}
	}
	return store.Result{Outcome: store.OK, Status: 204}
}

// EnableVersioning turns on object versions for the whole bucket.
func (s *Store) EnableVersioning(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(s.bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	return err
}

// PurgeVersions deletes every version and delete marker under the prefix
// and returns how many there were.
func (s *Store) PurgeVersions(ctx context.Context) (int, error) {
	n := 0
	pages := s3.NewListObjectVersionsPaginator(s.client, &s3.ListObjectVersionsInput{Bucket: aws.String(s.bucket), Prefix: aws.String(s.prefix)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return n, err
		}
		drop := func(key, version *string) error {
			_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: key, VersionId: version})
			n++
			return err
		}
		for _, v := range page.Versions {
			if err := drop(v.Key, v.VersionId); err != nil {
				return n, err
			}
		}
		for _, v := range page.DeleteMarkers {
			if err := drop(v.Key, v.VersionId); err != nil {
				return n, err
			}
		}
	}
	return n, nil
}
