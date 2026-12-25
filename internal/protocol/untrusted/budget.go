package untrusted

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	ErrNoRoom      = errors.New("too much is held of what others have sent")
	ErrNeverFits   = errors.New("more than one sender may ever make us hold")
	errShareIsOver = errors.New("the share was given back already")
)

// Budget is how many bytes we hold at most of what others send, over all of them together. Each of
// them has a share, which only grows with what has arrived. So whatever takes more room than it looks
// takes it from the other messages, and not from the rest of the process.
//
// One share gets a quarter of it at most. A large one, which is more than 1/128, only gets room while half
// of the budget stays free. So a few large ones do not keep out the small ones.
//
// If there is no room, a share that has nothing yet waits. Of those that have something already, one small and
// one large one can wait. The others get ErrNoRoom at once, and give back what they have. Otherwise all of them
// could wait for each other. docs/dev/rust-rewrite/spec/dht_memory_budget.spock is the model of this.
type Budget struct {
	limits limits
	mutex  sync.Mutex
	held   int
	waits  int
	// waiting has the share that waits although it has something, for the small ones and for the large ones.
	waiting [2]*Share
	// freed is closed as soon as somebody gives something back. Then there is a new one.
	freed chan struct{}
}

type limits struct {
	// all is for all shares together.
	all int
	// growing is how much all may have together after a large one has grown.
	growing int
	// share is for each of them.
	share int
	// small is up to where a share is not a large one.
	small int
}

func NewBudget(limit int) *Budget {
	return newBudget(limits{all: limit, growing: limit / 2, share: limit / 4, small: limit / 128})
}

func newBudget(l limits) *Budget {
	return &Budget{limits: l, freed: make(chan struct{})}
}

// Held returns how much all shares have together.
func (b *Budget) Held() int {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.held
}

// IsFilling returns whether a quarter is taken. The large shares can have twice as much together, so there
// is still time to give something back before anybody has to wait.
func (b *Budget) IsFilling() bool {
	return b.Held() >= b.limits.all/4
}

// Waits returns how often somebody found no room and had to wait for it.
func (b *Budget) Waits() int {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.waits
}

// Share returns an empty share. Whoever has it last has to release it.
func (b *Budget) Share() *Share {
	return &Share{budget: b}
}

// Share is what we hold of one sender. It is used by one goroutine at a time.
type Share struct {
	budget *Budget
	held   int
	over   bool
}

// Resize makes the share this large. If that is more than before and there is no room, it waits, but not for
// longer than the context. After an error the share is as it was, and whoever has it should release it.
func (s *Share) Resize(ctx context.Context, size int) error {
	freed, err := s.take(size)
	if freed != nil {
		s.budget.addWait()
	}

	for freed != nil {
		select {
		case <-ctx.Done():
			s.stopWaiting()
			return fmt.Errorf("%w: %w", ErrNoRoom, ctx.Err())
		case <-freed:
			freed, err = s.take(size)
		}
	}

	return err
}

func (b *Budget) addWait() {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.waits++
}

// take makes the share this large if there is room, and returns nothing. Otherwise it returns what to wait for, or
// ErrNoRoom if somebody else waits already.
func (s *Share) take(size int) (freed <-chan struct{}, err error) {
	b := s.budget

	b.mutex.Lock()
	defer b.mutex.Unlock()

	if s.over {
		return nil, errShareIsOver
	}

	if size > b.limits.share {
		return nil, ErrNeverFits
	}

	limit, waiting := b.limits.all, &b.waiting[0]
	if size > b.limits.small {
		limit, waiting = b.limits.growing, &b.waiting[1]
	}

	more := size - s.held
	if more > 0 && b.held+more > limit {
		if s.held > 0 {
			if *waiting != nil && *waiting != s {
				return nil, ErrNoRoom
			}

			*waiting = s
		}

		return b.freed, nil
	}

	b.forget(s)
	b.held += more
	s.held = size

	if more < 0 {
		close(b.freed)
		b.freed = make(chan struct{})
	}

	return freed, nil
}

func (s *Share) stopWaiting() {
	s.budget.mutex.Lock()
	defer s.budget.mutex.Unlock()

	s.budget.forget(s)
}

// forget lets another share wait in place of this one, if it does.
func (b *Budget) forget(s *Share) {
	for i, waiting := range b.waiting {
		if waiting == s {
			b.waiting[i] = nil
		}
	}
}

// Release gives everything back. It does no harm to call it twice, or on a share that is nil.
func (s *Share) Release() {
	if s != nil {
		_, _ = s.take(0)
		s.over = true
	}
}
