package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// errRateWaitBudget says the next retry window lies past this request's wait
// budget, so the caller should stop waiting and relay the 429 it has.
var errRateWaitBudget = errors.New("rate limit wait budget exceeded")

// rateLimitBackoff picks the pause after the streak-th consecutive rate-limit
// 429 when the upstream sent no reset header. A 1-minute TPM window does not
// clear in milliseconds, so steps start at 5s and cap at 30s with light jitter.
// A var for tests.
var rateLimitBackoff = func(streak int) time.Duration {
	step := min(5*time.Second<<min(max(streak-1, 0), 3), 30*time.Second)
	// +0..20% jitter so retries do not lock in phase with a rolling window.
	return step + time.Duration(rand.Int64N(int64(step/5)+1))
}

// rateGate paces retries for one (provider, model) pair after a rate-limit 429.
// Waiters share one cooldown window and send a single probe when it expires so
// concurrent sessions do not stampede a freshly recovered TPM bucket.
type rateGate struct {
	mu         sync.Mutex
	until      time.Time
	lastMarked time.Time
	streak     int
	probing    bool
	probeDone  chan struct{}
	now        func() time.Time
}

func newRateGate() *rateGate {
	return &rateGate{now: time.Now}
}

// record updates the shared backoff after a rate-limit 429 and returns when the
// next probe may run. Multiple in-flight requests from the same wave (sent
// before the previous 429 was recorded) share one streak step instead of
// compounding the backoff. A request that was sent before the previous 429 but
// finished so slowly that the current gate window is already past counts as a
// fresh wave: it still records, does not prematurely pull until forward.
func (g *rateGate) record(sentAt time.Time, hint time.Duration) time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	sameWave := !g.lastMarked.IsZero() && g.lastMarked.After(sentAt) && sentAt.Before(g.until)
	if !sameWave {
		g.streak++
		g.lastMarked = now
		d := hint
		if d <= 0 {
			d = rateLimitBackoff(g.streak)
		}
		if next := now.Add(d); next.After(g.until) {
			g.until = next
		}
	} else if hint > 0 {
		if next := now.Add(hint); next.After(g.until) {
			g.until = next
		}
	}
	return g.until
}

// clear resets backoff after a non-rate-limit answer from the upstream.
func (g *rateGate) clear() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.streak = 0
	g.until = time.Time{}
	g.lastMarked = time.Time{}
}

func (g *rateGate) probeReleaser(done chan struct{}) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			if g.probeDone == done {
				g.probing = false
				g.probeDone = nil
			}
			g.mu.Unlock()
			close(done)
		})
	}
}

// wait blocks until the gate allows a request to proceed. Healthy gates return
// immediately with zero wait; once a rate limit is active, only one waiter at a
// time probes after until expires while the rest wait for its outcome. The
// caller must invoke the returned release func after recording or clearing the
// attempt's outcome.
func (g *rateGate) wait(ctx context.Context, deadline time.Time) (func(), time.Duration, error) {
	var waited time.Duration
	for {
		g.mu.Lock()
		now := g.now()
		if !g.probing && !now.Before(g.until) {
			if g.streak == 0 {
				g.mu.Unlock()
				return func() {}, waited, nil
			}
			g.probing = true
			done := make(chan struct{})
			g.probeDone = done
			g.mu.Unlock()
			return g.probeReleaser(done), waited, nil
		}
		if g.probing {
			done := g.probeDone
			g.mu.Unlock()
			left := deadline.Sub(now)
			if left <= 0 {
				return nil, waited, errRateWaitBudget
			}
			t0 := time.Now()
			timer := time.NewTimer(left)
			select {
			case <-done:
				timer.Stop()
				waited += time.Since(t0)
				continue
			case <-timer.C:
				waited += time.Since(t0)
				return nil, waited, errRateWaitBudget
			case <-ctx.Done():
				timer.Stop()
				waited += time.Since(t0)
				return nil, waited, ctx.Err()
			}
		}
		sleep := g.until.Sub(now)
		left := deadline.Sub(now)
		g.mu.Unlock()
		if left <= 0 || sleep > left {
			return nil, waited, errRateWaitBudget
		}
		t0 := time.Now()
		timer := time.NewTimer(sleep)
		select {
		case <-timer.C:
			waited += time.Since(t0)
		case <-ctx.Done():
			timer.Stop()
			waited += time.Since(t0)
			return nil, waited, ctx.Err()
		}
	}
}

// rateGates holds one rateGate per (provider, model) across config reloads.
type rateGates struct {
	mu sync.Mutex
	m  map[[2]string]*rateGate
}

func (rg *rateGates) get(provider, model string) *rateGate {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	if rg.m == nil {
		rg.m = make(map[[2]string]*rateGate)
	}
	k := [2]string{provider, model}
	g, ok := rg.m[k]
	if !ok {
		g = newRateGate()
		rg.m[k] = g
	}
	return g
}

// reset clears rate-limit backoff for one provider, or all when provider is empty.
func (rg *rateGates) reset(provider string) {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	for k, g := range rg.m {
		if provider == "" || k[0] == provider {
			g.clear()
			delete(rg.m, k)
		}
	}
}
