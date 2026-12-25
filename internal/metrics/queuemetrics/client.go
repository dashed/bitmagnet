package queuemetrics

import (
	"context"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/metrics"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"gorm.io/gorm"
)

type Bucket struct {
	Queue           string
	Status          model.QueueJobStatus
	CreatedAtBucket time.Time
	RanAtBucket     time.Time
	Count           uint
	Latency         *time.Duration
}

type Request struct {
	BucketDuration metrics.BucketDuration
	Statuses       []model.QueueJobStatus
	Queues         []string
	StartTime      time.Time
	EndTime        time.Time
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
		filter.Require("status != 'pending' OR created_at >= ?", req.StartTime)
		filter.Require("status = 'pending' OR ran_at >= ?", req.StartTime)
	}

	if !req.EndTime.IsZero() {
		filter.Require("status != 'pending' OR created_at <= ?", req.EndTime)
		filter.Require("status = 'pending' OR ran_at <= ?", req.EndTime)
	}

	if req.Queues != nil {
		filter.Require("queue IN ?", req.Queues)
	}

	if req.Statuses != nil {
		filter.Require("status IN ?", req.Statuses)
	}

	params := append([]any{req.BucketDuration, req.BucketDuration}, filter.Params()...)

	var rawResult []rawBucket
	if err := c.db.WithContext(ctx).Raw(`select queue,
        status,
        date_trunc(?, created_at) as created_at_bucket,
        date_trunc(?, ran_at) as ran_at_bucket,
        count(*) as count,
        (date_part('epoch', sum(ran_at-run_after)) * INTERVAL '1 second') as latency
        from queue_jobs
       `+
		filter.SQL()+
		`
    group by queue, status, created_at_bucket, ran_at_bucket
    order by queue, status, created_at_bucket, ran_at_bucket`,
		params...,
	).Scan(&rawResult).Error; err != nil {
		return nil, err
	}

	result := make([]Bucket, len(rawResult))
	for i, raw := range rawResult {
		result[i] = raw.bucket()
	}

	return result, nil
}

type rawBucket struct {
	Queue           string
	Status          model.QueueJobStatus
	CreatedAtBucket time.Time
	RanAtBucket     time.Time
	Count           uint
	Latency         model.Duration
}

func (b rawBucket) bucket() Bucket {
	var latency *time.Duration

	if b.Latency > 0 {
		l := time.Duration(b.Latency)
		latency = &l
	}

	return Bucket{
		Queue:           b.Queue,
		Status:          b.Status,
		CreatedAtBucket: b.CreatedAtBucket,
		RanAtBucket:     b.RanAtBucket,
		Count:           b.Count,
		Latency:         latency,
	}
}
