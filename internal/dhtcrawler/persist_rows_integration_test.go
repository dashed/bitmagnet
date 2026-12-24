//go:build integration

package dhtcrawler

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/stretchr/testify/require"
)

// TestPersistRows saves batches for bitmagnet-dht-crawler/tests/save_pg/rows.rs, which compares the
// rows with those of the Rust crawler. A line on stdin has the info dictionaries of a batch, and the
// answer says that it is saved.
func TestPersistRows(t *testing.T) {
	dsn := os.Getenv("CRAWLER_ROWS_DSN")
	if dsn == "" {
		t.Skip("CRAWLER_ROWS_DSN not set, started by bitmagnet-dht-crawler/tests/save_pg/rows.rs")
	}

	db := openGorm(t, dsn, nil)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(nil, 1<<24)

	for in.Scan() {
		var infos []struct {
			Hash string `json:"hash"`
			Info string `json:"info"`
		}

		require.NoError(t, json.Unmarshal(in.Bytes(), &infos))

		batch := make([]infoHashWithMetaInfo, 0, len(infos))

		for _, info := range infos {
			hash, err := protocol.ParseID(info.Hash)
			require.NoError(t, err)

			raw, err := hex.DecodeString(info.Info)
			require.NoError(t, err)

			parsed, err := metainfo.ParseMetaInfoBytes(hash, raw)
			require.NoError(t, err)

			batch = append(batch, infoHashWithMetaInfo{
				nodeHasPeersForHash: nodeHasPeersForHash{infoHash: hash},
				metaInfo:            parsed,
			})
		}

		c, logged := newPersistingCrawler(db, len(batch))
		c.savePieces = true
		c.saveFilesThreshold = 3
		persistBatch(t, c, batch)
		requireCounted(t, c, len(batch))
		require.Zero(t, logged.Len())

		_, err := fmt.Fprintln(os.Stdout, "saved")
		require.NoError(t, err)
	}
}
