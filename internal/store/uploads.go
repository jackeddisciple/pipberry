package store

import (
	"context"
	"time"
)

// Upload is a multipart upload that was started and is neither completed
// nor aborted. Its parts are billed and no LIST of objects shows them.
type Upload struct {
	Key, ID string
	Started time.Time
}

// UploadMark says where a page of uploads ended. The zero mark is the start.
type UploadMark struct{ Key, ID string }

// Uploads is a store that can upload in parts.
type Uploads interface {
	// ListUploads returns a page of uploads and, if there are more, the mark
	// to go on from.
	ListUploads(ctx context.Context, after UploadMark) ([]Upload, *UploadMark, Result)
	// AbortUpload drops an upload and its parts. One that is gone is OK.
	AbortUpload(ctx context.Context, key, id string) Result
}
