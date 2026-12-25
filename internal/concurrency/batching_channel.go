package concurrency

import (
	"time"
)

type BatchingChannel[T any] interface {
	In() chan<- T
	Out() <-chan []T
}

type batchingChannel[T any] struct {
	input        chan T
	output       chan []T
	buffer       []T
	maxBatchSize int
	maxWaitTime  time.Duration
	ticker       *time.Ticker
	hurry        func() bool
}

// hurryInterval is how often a channel asks whether there is a hurry.
const hurryInterval = time.Second

func NewBatchingChannel[T any](capacity int, maxBatchSize int, maxWaitTime time.Duration) BatchingChannel[T] {
	return NewHurryingBatchingChannel[T](capacity, maxBatchSize, maxWaitTime, func() bool { return false })
}

// NewHurryingBatchingChannel is like NewBatchingChannel, but it also gives out a batch before its time
// while hurry returns true. So that the batches don't get too small, it asks once a second, and not while
// nobody has taken the batch before.
func NewHurryingBatchingChannel[T any](
	capacity int,
	maxBatchSize int,
	maxWaitTime time.Duration,
	hurry func() bool,
) BatchingChannel[T] {
	ch := &batchingChannel[T]{
		input:        make(chan T, capacity),
		output:       make(chan []T, 1),
		maxBatchSize: maxBatchSize,
		maxWaitTime:  maxWaitTime,
		ticker:       time.NewTicker(maxWaitTime),
		hurry:        hurry,
	}
	go ch.batch()

	return ch
}

func (ch *batchingChannel[T]) In() chan<- T {
	return ch.input
}

func (ch *batchingChannel[T]) Out() <-chan []T {
	return ch.output
}

func (ch *batchingChannel[T]) batch() {
	var next T

	var ok bool

	defer close(ch.output)

	hurryTicker := time.NewTicker(hurryInterval)
	defer hurryTicker.Stop()

	for {
		select {
		case next, ok = <-ch.input:
			if !ok {
				break
			}

			ch.buffer = append(ch.buffer, next)
			if len(ch.buffer) >= ch.maxBatchSize {
				ch.flush()
			}
		case <-ch.ticker.C:
			if len(ch.buffer) > 0 {
				ch.flush()
			}
		case <-hurryTicker.C:
			if len(ch.buffer) > 0 && len(ch.output) == 0 && ch.hurry() {
				ch.flush()
			}
		}
	}
}

func (ch *batchingChannel[T]) flush() {
	ch.ticker.Stop()
	batch := ch.buffer
	ch.buffer = nil
	ch.ticker.Reset(ch.maxWaitTime)
	ch.output <- batch
}
