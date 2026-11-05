package queue

import (
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
)

// The registration name is what QUEUE_SERVER_DISABLED_QUEUES must say to hand
// this queue over, and the queue server refuses to start when it differs from
// the realized handler's queue.
func TestRegistrationIsNamedForTheRealizedQueue(t *testing.T) {
	t.Parallel()

	gets := 0
	registration := New(Params{
		Dao: lazy.New(func() (*dao.Query, error) {
			gets++

			return &dao.Query{}, nil
		}),
	}).Handler

	if registration.Name != "process_torrent_batch" {
		t.Fatalf("registration name = %q, want process_torrent_batch", registration.Name)
	}

	if gets != 0 {
		t.Fatalf("registering realized the dao %d times, want 0", gets)
	}

	h, err := registration.Handler.Get()
	if err != nil {
		t.Fatalf("realize handler: %v", err)
	}

	if h.Queue != registration.Name || h.Concurrency != 1 || h.JobTimeout != 10*time.Minute {
		t.Fatalf(
			"realized handler = queue %q, concurrency %d, timeout %s; want %q, 1, 10m0s",
			h.Queue, h.Concurrency, h.JobTimeout, registration.Name,
		)
	}
}
