//go:build integration

package importer

import (
	"context"
	"sync"
	"time"
)

// handOverImport takes items in, and closes, the way the importer did before #54: the sender holds
// the lock while it hands each item to a loop. The Spock test that drives it must fail. A group is
// saved by today's code.
type handOverImport struct {
	*activeImport
	group    sync.WaitGroup
	stop     context.CancelFunc
	itemChan chan Item
}

func newHandOverImport(ctx context.Context, i importer, info Info) *handOverImport {
	loopCtx, stop := context.WithCancel(ctx)
	h := &handOverImport{
		activeImport: &activeImport{importer: i, mutex: &sync.RWMutex{}, ctx: loopCtx, info: info},
		stop:         stop,
		itemChan:     make(chan Item),
	}

	go h.run(loopCtx)

	return h
}

func (h *handOverImport) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			_ = h.Close()
			return
		case item, ok := <-h.itemChan:
			if !ok {
				return
			}

			go h.buffer(item)
		case <-time.After(h.maxWaitTime):
			go h.flush()
		}
	}
}

func (h *handOverImport) buffer(item Item) {
	defer h.group.Done()
	h.mutex.Lock()
	defer h.mutex.Unlock()

	h.itemBuffer = append(h.itemBuffer, item)
	if len(h.itemBuffer) >= int(h.bufferSize) {
		h.flushLocked()
	}
}

func (h *handOverImport) Import(items ...Item) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.stopped {
		return ErrImportClosed
	}

	h.group.Add(len(items))

	for _, item := range items {
		h.itemChan <- item
	}

	return nil
}

func (h *handOverImport) Drain() {
	h.group.Wait()
}

func (h *handOverImport) Close() error {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.flushLocked()

	if !h.stopped {
		h.stopped = true
		h.stop()
		close(h.itemChan)
	}

	return h.errors.OrNil()
}
