package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const tpm429Body = `{"error":{"code":"ModelAccountTpmRateLimitExceeded","message":"TPM (Tokens Per Minute) limit of the model is exceeded.","param":"","type":"TooManyRequests"}}`

func fastRateLimit(t *testing.T, d time.Duration) {
	t.Helper()
	orig := rateLimitBackoff
	rateLimitBackoff = func(int) time.Duration { return d }
	t.Cleanup(func() { rateLimitBackoff = orig })
}

func rateLimitRelay(t *testing.T, config string) (*Server, *httptest.Server, *syncBuffer) {
	t.Helper()
	t.Setenv("RELAY_TOKEN", "tok")
	logs := &syncBuffer{}
	srv, err := NewServer(writeConfig(t, config), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	relay := httptest.NewServer(srv)
	t.Cleanup(relay.Close)
	return srv, relay, logs
}

func TestRateLimitWaitsOutShortSpike(t *testing.T) {
	fastRateLimit(t, 40*time.Millisecond)
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, tpm429Body)
			return
		}
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer up.Close()

	_, relay, logs := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]
failover: {rate_limit_wait: 5s}
network: {retries: 0, keep_warm: 0s}
`, up.URL))

	resp, err := http.Post(relay.URL+"/v1/messages", "application/json", strings.NewReader(`{"model":"m"}`))
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || string(body) != `{"ok":true}` || calls.Load() != 3 {
		t.Fatalf("short TPM spike should recover transparently: status=%d body=%s calls=%d",
			resp.StatusCode, body, calls.Load())
	}
	if got := resp.Header.Get("X-Relay-Failover"); got != "" {
		t.Errorf("same-provider rate-limit wait must not set X-Relay-Failover, got %q", got)
	}
	if !waitUntil(2*time.Second, func() bool { return logs.count("msg=proxied") == 1 }) {
		t.Fatalf("missing proxied log:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "ModelAccountTpmRateLimitExceeded") {
		t.Errorf("error code should survive unmasked in logs:\n%s", logs.String())
	}
	proxied := logLines(t, logs, "proxied")
	if proxied[0]["rate_waited"] == "" {
		t.Errorf("proxied line should record rate_waited: %v", proxied[0])
	}
}

func TestRateLimitSharedGateSingleProbe(t *testing.T) {
	fastRateLimit(t, 60*time.Millisecond)
	var (
		phase         atomic.Int32 // 0 = initial wave 429, 1 = probe (still 429), 2 = recovered
		waveHits      atomic.Int32
		probeInFlight atomic.Int32
		maxProbeConc  atomic.Int32
		probeHits     atomic.Int32
		waveReady     = make(chan struct{})
	)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if phase.Load() == 0 {
			if waveHits.Add(1) == 3 {
				phase.Store(1)
				close(waveReady)
			} else {
				<-waveReady
			}
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, tpm429Body)
			return
		}
		if phase.Load() == 1 {
			cur := probeInFlight.Add(1)
			for {
				old := maxProbeConc.Load()
				if cur <= old || maxProbeConc.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(30 * time.Millisecond) // hold probe open so any stampede would overlap
			probeInFlight.Add(-1)
			if probeHits.Add(1) == 1 {
				// First probe still hits 429; next probe should recover.
				w.WriteHeader(http.StatusTooManyRequests)
				fmt.Fprint(w, tpm429Body)
				return
			}
			phase.Store(2)
		}
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer up.Close()

	_, relay, _ := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]
failover: {rate_limit_wait: 5s}
network: {retries: 0, keep_warm: 0s}
`, up.URL))

	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, body := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m"}`))
			if status != 200 || body != `{"ok":true}` {
				errs <- fmt.Errorf("got %d %q", status, body)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if got := maxProbeConc.Load(); got != 1 {
		t.Errorf("only one probe may test a rate-limited gate at a time, saw peak %d", got)
	}
	if got := probeHits.Load(); got != 2 {
		t.Errorf("expected exactly 2 probes before releasing waiters, saw %d", got)
	}
}

func TestRateLimitReleasesSlotWhileWaiting(t *testing.T) {
	fastRateLimit(t, 400*time.Millisecond)
	var m1Calls atomic.Int32
	m1First429 := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if strings.Contains(string(b), `"m2"`) {
			fmt.Fprint(w, `{"model":"m2"}`)
			return
		}
		if m1Calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, tpm429Body)
			close(m1First429)
			return
		}
		fmt.Fprint(w, `{"model":"m1"}`)
	}))
	defer up.Close()

	_, relay, logs := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m1, m2], max_concurrent: 1}]
failover: {rate_limit_wait: 5s}
network: {retries: 0, keep_warm: 0s}
`, up.URL))

	m1Done := make(chan int, 1)
	go func() {
		status, _ := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m1"}`))
		m1Done <- status
	}()

	<-m1First429
	// Wait until m1 is actually sleeping at the rate gate so m2 cannot race it
	// for the single concurrency slot.
	if !waitUntil(2*time.Second, func() bool {
		return logs.count("rate-limited; waiting to retry") > 0
	}) {
		t.Fatalf("m1 did not reach the rate gate:\n%s", logs.String())
	}

	start := time.Now()
	status, body := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m2"}`))
	if status != 200 || !strings.Contains(body, `"m2"`) {
		t.Fatalf("m2 should not be blocked while m1 waits on rate limit: %d %s", status, body)
	}
	if took := time.Since(start); took > 200*time.Millisecond {
		t.Errorf("m2 waited %v; m1 did not release its concurrency slot before sleeping", took)
	}
	if s := <-m1Done; s != 200 {
		t.Errorf("m1 should recover after the wait, got %d", s)
	}
}

func TestRateLimitGivesUpWithClientRetryHeaders(t *testing.T) {
	fastRateLimit(t, 50*time.Millisecond)
	cases := []struct {
		name           string
		upRetryAfter   string
		waitBudget     string
		wantRetryAfter string
		wantFast       bool // true when upstream Retry-After exceeds budget so we should not sleep
	}{
		{"no-header-gets-15s", "", "180ms", "15", false},
		{"short-header-preserved", "20", "100ms", "20", true},
		{"long-header-capped-and-not-slept", "120", "2s", "15", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.upRetryAfter != "" {
					w.Header().Set("Retry-After", tc.upRetryAfter)
				}
				w.WriteHeader(http.StatusTooManyRequests)
				fmt.Fprint(w, tpm429Body)
			}))
			defer up.Close()

			_, relay, logs := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]
failover: {rate_limit_wait: %s}
network: {retries: 0, keep_warm: 0s}
`, up.URL, tc.waitBudget))

			start := time.Now()
			resp, err := http.Post(relay.URL+"/v1/messages", "application/json", strings.NewReader(`{"model":"m"}`))
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			took := time.Since(start)
			if resp.StatusCode != 429 || !strings.Contains(string(body), "ModelAccountTpmRateLimitExceeded") {
				t.Fatalf("want relayed 429, got %d %s", resp.StatusCode, body)
			}
			if got := resp.Header.Get("X-Should-Retry"); got != "true" {
				t.Errorf("X-Should-Retry = %q, want true", got)
			}
			if got := resp.Header.Get("Retry-After"); got != tc.wantRetryAfter {
				t.Errorf("Retry-After = %q, want %q", got, tc.wantRetryAfter)
			}
			if tc.wantFast && (calls.Load() != 1 || took > 500*time.Millisecond) {
				t.Errorf("when Retry-After (%s) exceeds wait budget, should fail fast without sleeping: calls=%d took=%v",
					tc.upRetryAfter, calls.Load(), took)
			}
			if !tc.wantFast && calls.Load() < 2 {
				t.Errorf("expected retries within budget, calls=%d", calls.Load())
			}
			if tc.upRetryAfter != "" {
				if !waitUntil(2*time.Second, func() bool { return logs.count("msg=proxied") == 1 }) {
					t.Fatalf("missing proxied log:\n%s", logs.String())
				}
				proxied := logLines(t, logs, "proxied")
				if !strings.Contains(proxied[0]["ratelimit"], "Retry-After="+tc.upRetryAfter) {
					t.Errorf("proxied log should record upstream ratelimit header, got %v", proxied[0])
				}
			}
		})
	}
}

func TestQuota429IsNotWaitedOrRewritten(t *testing.T) {
	fastRateLimit(t, 50*time.Millisecond)
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, `{"error":{"type":"rate_limit_error","message":"今日额度已用完"}}`)
	}))
	defer up.Close()

	_, relay, _ := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]
failover: {rate_limit_wait: 5s}
network: {retries: 0, keep_warm: 0s}
`, up.URL))

	start := time.Now()
	resp, err := http.Post(relay.URL+"/v1/messages", "application/json", strings.NewReader(`{"model":"m"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 429 || calls.Load() != 1 || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("quota 429 must not be waited out: status=%d calls=%d took=%v",
			resp.StatusCode, calls.Load(), time.Since(start))
	}
	if resp.Header.Get("X-Should-Retry") != "" || resp.Header.Get("Retry-After") != "" {
		t.Errorf("quota 429 headers must be left untouched, got X-Should-Retry=%q Retry-After=%q",
			resp.Header.Get("X-Should-Retry"), resp.Header.Get("Retry-After"))
	}
}

func TestRateLimitFailsOverBeforeWaiting(t *testing.T) {
	fastRateLimit(t, time.Second)
	var aCalls, bCalls atomic.Int32
	upA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, tpm429Body)
	}))
	defer upA.Close()
	upB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bCalls.Add(1)
		fmt.Fprint(w, `{"from":"b"}`)
	}))
	defer upB.Close()

	_, relay, _ := rateLimitRelay(t, fmt.Sprintf(`
providers:
  - {name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}
  - {name: b, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}
failover: {rate_limit_wait: 10s}
network: {retries: 0, keep_warm: 0s}
`, upA.URL, upB.URL))

	start := time.Now()
	status, body := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m"}`))
	if status != 200 || body != `{"from":"b"}` || aCalls.Load() != 1 || bCalls.Load() != 1 {
		t.Fatalf("should fail over to b immediately: %d %s a=%d b=%d", status, body, aCalls.Load(), bCalls.Load())
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Errorf("failover should not wait at the rate gate, took %v", took)
	}
}

func TestRateLimitCancelledProbeDoesNotStallOtherWaiters(t *testing.T) {
	fastRateLimit(t, 40*time.Millisecond)
	var calls atomic.Int32
	probeStarted := make(chan struct{})
	releaseFirstProbe := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, tpm429Body)
		case 2:
			close(probeStarted)
			select {
			case <-r.Context().Done():
			case <-releaseFirstProbe:
			}
		default:
			fmt.Fprint(w, `{"recovered":true}`)
		}
	}))
	defer up.Close()
	defer close(releaseFirstProbe)

	_, relay, _ := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]
failover: {rate_limit_wait: 5s}
network: {retries: 0, keep_warm: 0s}
`, up.URL))

	ctx1, cancel1 := context.WithCancel(context.Background())
	req1, err := http.NewRequestWithContext(ctx1, http.MethodPost, relay.URL+"/v1/messages", strings.NewReader(`{"model":"m"}`))
	if err != nil {
		t.Fatal(err)
	}
	req1.Header.Set("Content-Type", "application/json")
	done1 := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req1)
		if resp != nil {
			resp.Body.Close()
		}
		done1 <- err
	}()

	// Wait until req1 is running the probe, then start req2 (which queues behind it)
	// and cancel req1. req2 must wake up, probe, and succeed.
	<-probeStarted
	done2 := make(chan string, 1)
	go func() {
		status, body := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m"}`))
		done2 <- fmt.Sprintf("%d:%s", status, body)
	}()
	time.Sleep(25 * time.Millisecond)
	cancel1()

	select {
	case got := <-done2:
		if got != `200:{"recovered":true}` {
			t.Fatalf("second waiter should take over and succeed, got %s", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("second waiter stalled after cancelled probe")
	}
	<-done1
}

func TestRateLimitWaitDisabledWhenZero(t *testing.T) {
	fastRateLimit(t, 20*time.Millisecond)
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, tpm429Body)
	}))
	defer up.Close()

	_, relay, _ := rateLimitRelay(t, fmt.Sprintf(`
providers: [{name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]
failover: {rate_limit_wait: 0s}
network: {retries: 0, keep_warm: 0s}
`, up.URL))

	status, _ := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m"}`))
	if status != 429 || calls.Load() != 1 {
		t.Fatalf("rate_limit_wait: 0s must not retry: status=%d calls=%d", status, calls.Load())
	}
}

func TestRateLimitConfigAndReset(t *testing.T) {
	t.Setenv("RELAY_TOKEN", "tok")
	base := "providers: [{name: a, base_url: https://a.example.com, auth: {env: RELAY_TOKEN}}]\n"
	cfg, err := LoadConfig(writeConfig(t, base))
	if err != nil || *cfg.Failover.RateLimitWait != 90*time.Second {
		t.Fatalf("default rate_limit_wait should be 90s: cfg=%v err=%v", cfg, err)
	}
	for _, bad := range []string{"-1s", "9m"} {
		if _, err := LoadConfig(writeConfig(t, base+"failover: {rate_limit_wait: "+bad+"}\n")); err == nil {
			t.Errorf("rate_limit_wait=%s should be rejected", bad)
		}
	}

	var gates rateGates
	g := gates.get("a", "m")
	g.record(time.Now().Add(-time.Second), time.Hour)
	gates.reset("a")
	release, waited, err := gates.get("a", "m").wait(context.Background(), time.Now().Add(time.Second))
	if err != nil || waited != 0 {
		t.Fatalf("reset should clear active gate: waited=%v err=%v", waited, err)
	}
	release()
}

func TestRateGateRecordStaleResponseStartsFreshWave(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	var backoffCalls []int
	orig := rateLimitBackoff
	rateLimitBackoff = func(streak int) time.Duration {
		backoffCalls = append(backoffCalls, streak)
		return time.Duration(streak) * 5 * time.Second
	}
	t.Cleanup(func() { rateLimitBackoff = orig })

	g := newRateGate()
	g.now = func() time.Time { return now }

	// Wave 1: request sent at t-10 saw 429 at t=0; streak=1, gate until t+5s.
	until1 := g.record(now.Add(-10*time.Second), 0)
	if !until1.Equal(now.Add(5*time.Second)) || g.streak != 1 {
		t.Fatalf("wave 1 until=%v streak=%d, want +5s/1", until1, g.streak)
	}

	// Stale response: request sent at t-8 but its 429 arrives at t+10 — after
	// wave 1's window closed. It must start a fresh wave: streak=2, until=+10s.
	now = now.Add(10 * time.Second)
	until2 := g.record(now.Add(-8*time.Second), 0)
	if g.streak != 2 {
		t.Errorf("stale response must start a fresh wave: streak=%d, want 2", g.streak)
	}
	if !until2.Equal(now.Add(10 * time.Second)) {
		t.Errorf("fresh wave until=%v, want +10s", until2)
	}
	if len(backoffCalls) != 2 || backoffCalls[0] != 1 || backoffCalls[1] != 2 {
		t.Errorf("backoff sequence = %v, want [1 2]", backoffCalls)
	}
}
