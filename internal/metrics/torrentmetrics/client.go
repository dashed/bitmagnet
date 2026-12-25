package torrentmetrics

import (
	"context"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/metrics"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"gorm.io/gorm"
)

type Bucket struct {
	Source  string
	Bucket  time.Time
	Updated bool
	Count   uint
}

type Request struct {
	BucketDuration metrics.BucketDuration
	Sources        []string
	StartTime      time.Time
	EndTime        time.Time
	Updated        model.NullBool
}

type Client interface {
	Request(context.Context, Request) ([]Bucket, error)
}

type client struct {
	db *gorm.DB
}

func (c client) Request(ctx context.Context, req Request) ([]Bucket, error) {
	var filter metrics.Filter
	if !req.StartTime.IsZero() {
		filter.Require("updated_at >= ?", req.StartTime)
	}

	if !req.EndTime.IsZero() {
		filter.Require("updated_at <= ?", req.EndTime)
	}

	if req.Sources != nil {
		filter.Require("source IN ?", req.Sources)
	}

	if req.Updated.Valid {
		sign := ">"
		if !req.Updated.Bool {
			sign = "<="
		}

		filter.Require("updated_at " + sign + " (created_at + interval '1 hour')")
	}

	params := append([]any{req.BucketDuration}, filter.Params()...)

	var result []Bucket
	if err := c.db.WithContext(ctx).Raw(`select
        source,
        date_trunc(?, updated_at) as bucket,
        updated_at > (created_at + interval '1 hour') as updated,
        count(*) as count
        from torrents_torrent_sources
       `+
		filter.SQL()+
		`
    group by source, bucket, updated
    order by source, bucket, updated`,
		params...,
	).Scan(&result).Error; err != nil {
		return nil, err
	}

	return result, nil
}
