package auth

import (
	"container/list"
	"sync"
	"time"

	"github.com/go-chi/httprate"
)

// boundedCounter is an httprate.LimitCounter that tracks at most max keys.
//
// The stock counter grows with every distinct key it sees. This one keeps one
// entry per key holding that key's current and previous window counts, and
// bounds the number of entries. Entries are only ever removed once their
// windows have expired, so an identity that is being limited is never reset by
// other keys arriving. When the table is full of live entries, a key that is
// not already tracked is counted in a single shared overflow entry that is
// limited exactly like any other key: the overflow keys as a group get one
// quota, which is deliberately conservative. Tracked keys are unaffected.
type boundedCounter struct {
	mu       sync.Mutex
	max      int
	window   time.Duration
	order    *list.List // front = most recently incremented
	items    map[string]*list.Element
	overflow counterEntry
}

type counterEntry struct {
	key       string
	cur, prev windowCount
}

type windowCount struct {
	start time.Time
	n     int
}

var _ httprate.LimitCounter = (*boundedCounter)(nil)

func newBoundedCounter(max int) *boundedCounter {
	if max <= 0 {
		max = defaultMaxTrackedKeys
	}
	return &boundedCounter{
		max:    max,
		window: time.Minute,
		order:  list.New(),
		items:  make(map[string]*list.Element),
	}
}

func (c *boundedCounter) Config(_ int, windowLength time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if windowLength > 0 {
		c.window = windowLength
	}
}

// bump records one request in the window starting at cur.
func (e *counterEntry) bump(cur time.Time, window time.Duration) {
	switch {
	case e.cur.n > 0 && e.cur.start.Equal(cur):
		e.cur.n++
	case e.cur.n > 0 && e.cur.start.Equal(cur.Add(-window)):
		e.prev, e.cur = e.cur, windowCount{start: cur, n: 1}
	default: // nothing recent: both stored windows are stale
		e.prev, e.cur = windowCount{}, windowCount{start: cur, n: 1}
	}
}

// counts returns the entry's counts for the windows starting at cur and prev.
func (e *counterEntry) counts(cur, prev time.Time) (int, int) {
	var c, p int
	for _, w := range []windowCount{e.cur, e.prev} {
		if w.n == 0 {
			continue
		}
		if w.start.Equal(cur) {
			c = w.n
		} else if w.start.Equal(prev) {
			p = w.n
		}
	}
	return c, p
}

// sweep drops entries whose windows no longer count toward a request in the
// window starting at cur. Entries are ordered by last increment, so the stale
// ones are all at the back.
func (c *boundedCounter) sweep(cur time.Time) {
	stale := cur.Add(-c.window) // an entry last touched before this contributes nothing
	for el := c.order.Back(); el != nil; el = c.order.Back() {
		e := el.Value.(*counterEntry)
		if !e.cur.start.Before(stale) {
			return
		}
		c.order.Remove(el)
		delete(c.items, e.key)
	}
	if c.overflow.cur.n > 0 && c.overflow.cur.start.Before(stale) {
		c.overflow = counterEntry{}
	}
}

func (c *boundedCounter) Increment(key string, currentWindow time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep(currentWindow)
	if el, ok := c.items[key]; ok {
		el.Value.(*counterEntry).bump(currentWindow, c.window)
		c.order.MoveToFront(el)
		return nil
	}
	if c.order.Len() >= c.max {
		c.overflow.bump(currentWindow, c.window)
		return nil
	}
	e := &counterEntry{key: key}
	e.bump(currentWindow, c.window)
	c.items[key] = c.order.PushFront(e)
	return nil
}

func (c *boundedCounter) Get(key string, currentWindow, previousWindow time.Time) (int, int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep(currentWindow)
	if el, ok := c.items[key]; ok {
		cur, prev := el.Value.(*counterEntry).counts(currentWindow, previousWindow)
		return cur, prev, nil
	}
	if c.order.Len() >= c.max {
		cur, prev := c.overflow.counts(currentWindow, previousWindow)
		return cur, prev, nil
	}
	return 0, 0, nil
}

// len reports how many keys are tracked (for tests).
func (c *boundedCounter) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}
