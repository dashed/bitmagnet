package ktable

import (
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/assert"
)

// Whoever has a node sees what has happened to it since, as the crawler's workers need it.
func TestNodeIsCurrent(t *testing.T) {
	t.Parallel()

	table, _ := newTestTable(t)
	id := protocol.RandomNodeID()
	table.PutNode(id, testAddr(1))

	given := table.GetClosestNodes(id)[0]
	assert.Equal(t, id, given.ID())
	assert.Equal(t, testAddr(1), given.Addr())
	assert.True(t, given.Time().IsZero())
	assert.True(t, given.IsSampleInfoHashesCandidate())

	table.PutNode(id, testAddr(2), NodeResponded())
	assert.Equal(t, testAddr(2), given.Addr())
	assert.WithinDuration(t, time.Now(), given.Time(), time.Minute)
	assert.False(t, given.IsSampleInfoHashesCandidate())
	assert.False(t, given.Dropped())

	table.DropNode(id, errTest)
	assert.True(t, given.Dropped())

	// A node with the same ID that comes later is another one.
	table.PutNode(id, testAddr(3))
	assert.True(t, given.Dropped())
	assert.Equal(t, testAddr(2), given.Addr())
}

// Whoever reads a node while it changes gets one whole address. Run it with -race.
func TestNodeIsReadWhileItChanges(t *testing.T) {
	t.Parallel()

	table, _ := newTestTable(t)
	id := protocol.RandomNodeID()
	table.PutNode(id, testAddr(0))

	given := table.GetClosestNodes(id)[0]

	var wait sync.WaitGroup

	for range 4 {
		wait.Add(1)

		go func() {
			defer wait.Done()

			for range 10_000 {
				addr := given.Addr()
				if addr != testAddr(0) && addr != testAddr(0x10101) {
					t.Errorf("unexpected %s", addr)
				}

				_ = given.Time()
				_ = given.Dropped()
				_ = given.IsSampleInfoHashesCandidate()
			}
		}()
	}

	for n := range 10_000 {
		table.PutNode(id, testAddr(n%2*0x10101), NodeResponded(), NodeBep51Support(n%3 == 0),
			NodeSampleInfoHashesRes(1, 2, time.Now()))
	}

	wait.Wait()
}
