package auth

import (
	"container/list"
	"sync"
	"time"

	"github.com/go-chi/httprate"
)

// lruCounter is an httprate.LimitCounter that keeps at most max counters. The
// stock counter grows with every distinct key it sees and only drops entries
// by age, so a stream of new keys makes it grow without bound; this one evicts
// the least recently used counter instead. The cost of eviction is that an
// evicted key starts from zero again, which only happens when more than max
// keys are active at once.
type lruCounter struct {
	mu    sync.Mutex
	max   int
	order *list.List // front = most recently used
	items map[uint64]*list.Element
}

type lruEntry struct {
	key   uint64
	value int
}

var _ httprate.LimitCounter = (*lruCounter)(nil)

func newLRUCounter(max int) *lruCounter {
	if max <= 0 {
		max = defaultMaxTrackedKeys
	}
	return &lruCounter{max: max, order: list.New(), items: make(map[uint64]*list.Element)}
}

func (c *lruCounter) Config(int, time.Duration) {}

func (c *lruCounter) Increment(key string, currentWindow time.Time) error {
	hk := httprate.LimitCounterKey(key, currentWindow)
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[hk]; ok {
		el.Value.(*lruEntry).value++
		c.order.MoveToFront(el)
		return nil
	}
	c.items[hk] = c.order.PushFront(&lruEntry{key: hk, value: 1})
	for c.order.Len() > c.max {
		last := c.order.Back()
		c.order.Remove(last)
		delete(c.items, last.Value.(*lruEntry).key)
	}
	return nil
}

func (c *lruCounter) Get(key string, currentWindow, previousWindow time.Time) (int, int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	get := func(w time.Time) int {
		el, ok := c.items[httprate.LimitCounterKey(key, w)]
		if !ok {
			return 0
		}
		c.order.MoveToFront(el)
		return el.Value.(*lruEntry).value
	}
	return get(currentWindow), get(previousWindow), nil
}

// len reports how many counters are held (for tests).
func (c *lruCounter) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}
