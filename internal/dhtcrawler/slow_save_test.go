package dhtcrawler

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// stuckDatabase lets everybody wait until it is let go, and then it refuses them all.
type stuckDatabase struct {
	letGo         chan struct{}
	saves, atOnce atomic.Int64
	most          atomic.Int64
}

func (d *stuckDatabase) Connect(context.Context) (driver.Conn, error) {
	d.saves.Add(1)
	d.most.Store(max(d.most.Load(), d.atOnce.Add(1)))

	defer d.atOnce.Add(-1)

	<-d.letGo

	return nil, errors.New("the database is gone")
}

func (*stuckDatabase) Driver() driver.Driver { return nil }

// While the memory fills up and the database hangs, there is one save, and one batch that waits for it.
// If the saves fail in the end, everything is given back all the same.
func TestSlowSavesThatFail(t *testing.T) {
	t.Parallel()

	database := &stuckDatabase{letGo: make(chan struct{})}
	db, err := gorm.Open(
		postgres.New(postgres.Config{Conn: sql.OpenDB(database)}),
		&gorm.Config{DisableAutomaticPing: true, Logger: logger.Discard},
	)
	require.NoError(t, err)

	budget := untrusted.NewBudget(10_000)
	// Peers that are being read take a quarter, so there is a hurry all the time.
	require.NoError(t, budget.Share().Resize(context.Background(), 2_500))

	c, _ := replyCrawler(replies{})
	c.dao = dao.Use(db)
	c.blockingManager = noBlocking{}
	c.logger = zap.NewNop().Sugar()
	c.persistTorrents = newPersistTorrents(budget)
	c.persistedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "persisted"}, []string{"entity"})
	c.torrentsDropped = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dropped"}, []string{"reason"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runPersistTorrents(ctx)

	add := func(id byte) {
		share := budget.Share()
		require.NoError(t, share.Resize(ctx, 50))

		c.persistTorrents.In() <- infoHashWithMetaInfo{
			nodeHasPeersForHash: nodeHasPeersForHash{infoHash: protocol.ID{id}},
			held:                share,
		}
	}
	soon := func(is func() bool) {
		require.Eventually(t, is, 20*time.Second, 10*time.Millisecond)
	}

	add(1)
	soon(func() bool { return database.saves.Load() == 1 })
	add(2)
	soon(func() bool { return len(c.persistTorrents.Out()) == 1 })

	// These wait for their turn, and then they go out together.
	for id := byte(3); id < 6; id++ {
		add(id)
		time.Sleep(1200 * time.Millisecond)
	}

	assert.Equal(t, int64(1), database.saves.Load())
	assert.Equal(t, 2_500+5*50, budget.Held())

	close(database.letGo)
	soon(func() bool { return budget.Held() == 2_500 })
	// There were three batches, and each of them is tried three times.
	assert.Equal(t, int64(3*3), database.saves.Load())
	assert.Equal(t, int64(1), database.most.Load())
}
