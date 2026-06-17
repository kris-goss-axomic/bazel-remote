package backendproxy

import (
	"io"
	"sync/atomic"

	"github.com/buchgr/bazel-remote/v2/cache"
)

// pendingUploads counts proxy uploads that have been accepted into the queue
// but have not yet finished uploading to the backend (queued + in-flight).
//
// Upstream bazel-remote uploads to proxy backends (S3, etc.) asynchronously and
// has no way to wait for the queue to drain: on shutdown, queued and in-flight
// uploads are abandoned. When bazel-remote runs as an ephemeral CI sidecar that
// is killed at job end, large uploads routinely never reach the backend, so the
// next run re-misses them. Exposing this counter (via the /status page) lets an
// operator or CI step poll until uploads have drained before letting the
// process exit. See PendingUploads / UploadQueued.
var pendingUploads atomic.Int64

// PendingUploads returns the number of queued + in-flight proxy uploads.
func PendingUploads() int64 {
	return pendingUploads.Load()
}

// UploadQueued must be called by a proxy immediately after it successfully
// enqueues an UploadReq, so the pending count reflects it. Uploads dropped
// because the queue is full must NOT call this (they are never processed).
func UploadQueued() {
	pendingUploads.Add(1)
}

type UploadReq struct {
	Hash        string
	LogicalSize int64
	SizeOnDisk  int64
	Kind        cache.EntryKind
	Rc          io.ReadCloser
}

type Uploader interface {
	UploadFile(item UploadReq)
}

func StartUploaders(u Uploader, numUploaders int, maxQueuedUploads int) chan UploadReq {
	if maxQueuedUploads <= 0 || numUploaders <= 0 {
		return nil
	}

	uploadQueue := make(chan UploadReq, maxQueuedUploads)

	for i := 0; i < numUploaders; i++ {
		go func() {
			for item := range uploadQueue {
				// Decrement once the upload completes (or fails) so the
				// counter pairs with UploadQueued() at the enqueue site. The
				// defer keeps the count accurate even if UploadFile panics.
				func() {
					defer pendingUploads.Add(-1)
					u.UploadFile(item)
				}()
			}
		}()
	}

	return uploadQueue
}
