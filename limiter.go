package main

import (
	"container/list"
	"context"
	"errors"
	"path"
	"sync"
	"time"
)

// limiter caps how many requests are in flight to one provider. Some
// gateways answer a fifth concurrent request with 429 "this key allows 4
// concurrent requests"; queueing locally turns that into a short wait instead
// of a rejected request and a client-side retry.
//
// Waiters are served FIFO within two classes, priority first. Priority is for
// the interactive model: background traffic (Claude Code's haiku calls) is
// twice its volume and used to hold every slot while the main turn queued.
// reserved slots are never given to normal requests, so a priority request
// usually finds one free without waiting at all.
//
// Strict priority starves: while priority requests keep arriving, a normal one
// never reaches the front. So a normal request that has waited
// normalPromoteAfter is served like a priority one, in arrival order. Normal
// requests still never hold more than n-reserved slots.
type limiter struct {
	n, reserved int // n <= 0: unlimited

	mu          sync.Mutex
	inUse       int
	normalInUse int          // of inUse, held by normal requests
	waiters     [2]list.List // [normal, priority] of *waiter
}

type waiter struct {
	ready   chan struct{}
	since   time.Time
	granted bool // set under mu when a slot is handed over
}

// normalPromoteAfter is how long a normal request queues behind priority ones
// before it is served like them; a var for tests.
var normalPromoteAfter = 30 * time.Second

func newLimiter(n, reserved int) *limiter {
	if n <= 0 {
		return &limiter{}
	}
	return &limiter{n: n, reserved: min(max(reserved, 0), n-1)}
}

func (l *limiter) limit() int { return max(l.n, 0) }

// counts reports slots in use and waiters per class.
func (l *limiter) counts() (inUse, waiting, waitingPriority int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inUse, l.waiters[classNormal].Len() + l.waiters[classPriority].Len(), l.waiters[classPriority].Len()
}

const (
	classNormal = iota
	classPriority
	classNone = -1
)

func class(priority bool) int {
	if priority {
		return classPriority
	}
	return classNormal
}

func (l *limiter) releaser(c int) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.giveBack(c)
		})
	}
}

// giveBack returns a slot held by class c and passes it on. Called with mu held.
func (l *limiter) giveBack(c int) {
	l.inUse--
	if c == classNormal {
		l.normalInUse--
	}
	l.handOver()
}

// front returns the class's longest-waiting request, nil if none. Called with mu held.
func (l *limiter) front(c int) *waiter {
	if e := l.waiters[c].Front(); e != nil {
		return e.Value.(*waiter)
	}
	return nil
}

// next picks the class whose first waiter takes a slot now, classNone if none
// may. Called with mu held.
func (l *limiter) next(now time.Time) int {
	if l.inUse >= l.n {
		return classNone
	}
	normal, priority := l.front(classNormal), l.front(classPriority)
	promoted := normal != nil && l.normalInUse < l.n-l.reserved && now.Sub(normal.since) >= normalPromoteAfter
	switch {
	case promoted && (priority == nil || normal.since.Before(priority.since)):
		return classNormal
	case priority != nil:
		return classPriority
	case normal != nil && l.inUse < l.n-l.reserved:
		return classNormal
	}
	return classNone
}

// handOver gives free slots to the waiters next in line. Called with mu held.
func (l *limiter) handOver() {
	now := time.Now()
	for c := l.next(now); c != classNone; c = l.next(now) {
		w := l.waiters[c].Remove(l.waiters[c].Front()).(*waiter)
		w.granted = true
		l.inUse++
		if c == classNormal {
			l.normalInUse++
		}
		close(w.ready)
	}
}

// acquire waits for a slot until ctx ends and reports how long it waited.
func (l *limiter) acquire(ctx context.Context, priority bool) (func(), time.Duration, error) {
	if l.n <= 0 {
		return func() {}, 0, nil
	}
	c := class(priority)
	w := &waiter{ready: make(chan struct{}), since: time.Now()}
	l.mu.Lock()
	e := l.waiters[c].PushBack(w)
	l.handOver()
	granted := w.granted
	l.mu.Unlock()
	if granted {
		return l.releaser(c), 0, nil
	}

	// Slots are handed over when one is released; nothing else would notice a
	// normal request coming of age while a reserved slot sits free.
	var promote <-chan time.Time
	if !priority {
		t := time.NewTimer(normalPromoteAfter)
		defer t.Stop()
		promote = t.C
	}
	for {
		select {
		case <-w.ready:
			return l.releaser(c), time.Since(w.since), nil
		case <-promote:
			promote = nil
			l.mu.Lock()
			l.handOver()
			l.mu.Unlock()
		case <-ctx.Done():
			l.mu.Lock()
			defer l.mu.Unlock()
			if w.granted { // the slot arrived as the client gave up: pass it on
				l.giveBack(c)
			} else {
				l.waiters[c].Remove(e)
			}
			return nil, time.Since(w.since), ctx.Err()
		}
	}
}

// tryAcquire takes a slot only if one is free for normal requests right now.
func (l *limiter) tryAcquire() (func(), bool) {
	if l.n <= 0 {
		return func() {}, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.waiters[classNormal].Len()+l.waiters[classPriority].Len() > 0 || l.inUse >= l.n-l.reserved {
		return nil, false
	}
	l.inUse++
	l.normalInUse++
	return l.releaser(classNormal), true
}

// limiters keeps one limiter per provider across config reloads; a provider
// gets a fresh one only when its limits change (holders of the old one still
// release into it, so nothing leaks).
type limiters struct {
	mu sync.Mutex
	m  map[string]*limiter
}

func (ls *limiters) get(p ProviderConfig) *limiter {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if ls.m == nil {
		ls.m = make(map[string]*limiter)
	}
	want := newLimiter(p.MaxConcurrent, p.ReservedSlots)
	l, ok := ls.m[p.Name]
	if !ok || l.n != want.n || l.reserved != want.reserved {
		l = want
		ls.m[p.Name] = l
	}
	return l
}

// isPriority reports whether model matches one of the provider's priority globs.
func isPriority(p ProviderConfig, model string) bool {
	model = NormalizeModel(model)
	for _, g := range p.PriorityModels {
		if ok, _ := path.Match(g, model); ok { // globs are validated at load
			return true
		}
	}
	return false
}

// slotPolicy says how a request may wait for a provider slot; it travels in
// the context so every caller of send keeps its signature.
type slotPolicy int

const (
	slotWait  slotPolicy = iota // client requests: queue as long as the client waits
	slotTry                     // keep-warm: only if a slot is free right now
	slotBrief                   // model listings: wait a little, then skip
)

const slotBriefWait = 5 * time.Second

type slotPolicyKey struct{}

func withSlotPolicy(ctx context.Context, p slotPolicy) context.Context {
	return context.WithValue(ctx, slotPolicyKey{}, p)
}

// requestModelKey carries the client's model to takeSlot, for priority and logs.
type requestModelKey struct{}

func withRequestModel(ctx context.Context, model string) context.Context {
	return context.WithValue(ctx, requestModelKey{}, model)
}

func requestModel(ctx context.Context) string {
	m, _ := ctx.Value(requestModelKey{}).(string)
	return m
}

var errNoSlot = errors.New("provider concurrency limit reached")

// takeSlot acquires a slot for provider under the context's policy.
func (s *Server) takeSlot(ctx context.Context, p *provider) (func(), error) {
	lim := s.limits.get(p.cfg)
	policy, _ := ctx.Value(slotPolicyKey{}).(slotPolicy)
	switch policy {
	case slotTry:
		if release, ok := lim.tryAcquire(); ok {
			return release, nil
		}
		return nil, errNoSlot
	case slotBrief:
		bctx, cancel := context.WithTimeout(ctx, slotBriefWait)
		defer cancel()
		release, _, err := lim.acquire(bctx, false)
		if err != nil {
			return nil, errNoSlot
		}
		return release, nil
	}
	model := requestModel(ctx)
	priority := isPriority(p.cfg, model)
	release, waited, err := lim.acquire(ctx, priority)
	attrs := []any{"provider", p.cfg.Name, "model", model, "priority", priority, "limit", lim.limit(),
		"waited", waited.Round(time.Millisecond)}
	if err != nil {
		// The client hung up (or timed out) in the queue; without this line a
		// request that never got a slot leaves no trace at all.
		s.log.Info("gave up waiting for a provider slot", attrs...)
		return nil, err
	}
	if waited > 0 {
		s.log.Info("waited for a free provider slot", attrs...)
	}
	return release, nil
}
