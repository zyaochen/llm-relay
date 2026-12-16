package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxRequestBody = 256 << 20
	maxErrorPeek   = 64 << 10

	// statusOriginTimeout is Cloudflare's 524: the gateway's origin sent no
	// response headers within 120s.
	statusOriginTimeout = 524
	// statusOverloaded is Anthropic's 529 overloaded status.
	statusOverloaded = 529

	// clientMaxRetryAfter is Claude Code's Retry-After cutoff: anything above
	// 60s becomes a final error (tengu_api_retry_after_too_long).
	clientMaxRetryAfter = 60 * time.Second
	// rateLimitClientRetryAfter nudges a client handing off after the relay's
	// own wait so it does not burn its early retries in a 1-5s burst.
	rateLimitClientRetryAfter = "15"
	// maxGatewayRetryAfter caps how long a same-provider transient 5xx retry
	// will sleep for an upstream Retry-After; longer waits hand back to the client.
	maxGatewayRetryAfter = 10 * time.Second
)

func isTransientGatewayStatus(code int) bool {
	return code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout ||
		code == statusOverloaded
}

func isCountTokensPath(p string) bool {
	return strings.HasSuffix(p, "/messages/count_tokens")
}

var hopHeaders = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// streamErrRe marks an in-stream error event as a capacity problem worth a cooldown.
var streamErrRe = regexp.MustCompile(`(?i)overloaded|rate.?limit|quota|capacity|unavailable`)

// proxy forwards one model request, failing over across the providers that
// serve the same model. A provider is committed to only once its status is
// known and before any byte reaches the client, so the client never sees a
// half answer; failover shows up only in the X-Relay-* headers and the log.
func (s *Server) proxy(w http.ResponseWriter, r *http.Request, st *state) {
	start := time.Now()
	s.active.Add(1)
	defer s.active.Add(-1)
	body, reqModel, candidates, ok := s.readModelRequest(w, r, st)
	if !ok {
		return
	}
	model := NormalizeModel(reqModel)
	r = r.WithContext(withRequestModel(r.Context(), model))
	if isCountTokensPath(r.URL.Path) {
		var eligible []string
		for _, c := range candidates {
			if !s.noCountTokens.unsupported(c) {
				eligible = append(eligible, c)
			}
		}
		if len(eligible) == 0 {
			s.log.Debug("count_tokens unsupported (cached)", "provider", candidates[0], "model", reqModel)
			w.Header().Set("X-Relay-Provider", candidates[0])
			w.Header().Set("X-Relay-Cached", "count_tokens-404")
			writeJSON(w, http.StatusNotFound, map[string]any{
				"type":  "error",
				"error": map[string]string{"type": "not_found_error", "message": "relay: provider does not support count_tokens"},
			})
			return
		}
		candidates = eligible
	}

	// Each pass tries every candidate once. If none gave any HTTP answer the
	// network is down (seen: 30 min with DNS failing for internal and external
	// hosts alike); hold the request and try again rather than failing fast,
	// since nothing has reached the client yet.
	var held time.Time
	for n := 0; ; n++ {
		out := s.pass(r, st, reqModel, model, candidates, body)
		if r.Context().Err() != nil {
			if out.resp != nil {
				out.resp.Body.Close()
			}
			return // client went away
		}
		if out.resp != nil {
			if !held.IsZero() {
				s.log.Info("network outage: request recovered", "model", reqModel,
					"held", time.Since(held).Round(time.Second))
			}
			s.relay(w, r, st, out, reqModel, start)
			return
		}
		// Only a provider that could not be reached at all, with none answering,
		// looks like the network being down. A gateway that answered or a
		// credential that could not be obtained is nothing to wait out.
		wait := time.Duration(0)
		if out.offline && !out.answered {
			wait = *st.cfg.Network.OutageWait
			s.outageSince.CompareAndSwap(0, time.Now().UnixNano())
		}
		if held.IsZero() {
			held = time.Now()
			if wait > 0 {
				s.log.Warn("network outage: holding request", "model", reqModel, "max", wait,
					"tried", strings.Join(out.trail, " > "))
			}
		}
		left := wait - time.Since(held)
		if left <= 0 {
			msg := out.unansweredMessage(model)
			s.notProxied(r, http.StatusServiceUnavailable, msg, "model", reqModel)
			writeRetryable(w, "relay: "+msg)
			return
		}
		select {
		case <-time.After(min(outageBackoff(n), left)):
		case <-r.Context().Done():
			return
		}
	}
}

// readModelRequest reads the body and finds the providers for its model,
// answering the client itself (ok false) when either fails.
func (s *Server) readModelRequest(w http.ResponseWriter, r *http.Request, st *state) (body []byte, model string,
	candidates []string, ok bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBody))
	if err != nil {
		s.refuse(w, r, http.StatusRequestEntityTooLarge, "read body: "+err.Error())
		return nil, "", nil, false
	}
	var req struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		s.refuse(w, r, http.StatusBadRequest, "body is not JSON")
		return nil, "", nil, false
	}
	candidates, err = st.router.Candidates(req.Model)
	if err != nil {
		// The client is told every known model; the log only needs the one asked for.
		s.notProxied(r, http.StatusBadRequest, "no provider for the model", "model", req.Model)
		writeError(w, http.StatusBadRequest, "relay: "+err.Error())
		return nil, "", nil, false
	}
	return body, req.Model, candidates, true
}

// outageBackoff paces re-tries while the network is down; a var for tests.
var outageBackoff = func(n int) time.Duration {
	return min(time.Second<<min(n, 4), 10*time.Second)
}

// outcome is what one pass over the candidates came to.
type outcome struct {
	resp       *http.Response // the answer to relay (possibly a final error answer); nil when none is left
	name       string         // the provider that gave resp
	trail      []string       // providers that failed before it, each with its reason
	answered   bool           // some provider gave an HTTP response
	offline    bool           // some provider could not be reached at all
	credErr    error          // some provider's credential could not be obtained
	errBody    string         // what an error answer in resp says, condensed for the log
	failKind   failKind       // classification of resp, if it is an error answer
	rateLimit  string         // rate-limit headers from a 429 resp, for the log
	rateWaited time.Duration  // time spent waiting at the rate-limit gate
}

// unansweredMessage says why no provider answered.
func (o outcome) unansweredMessage(model string) string {
	msg := "every provider unreachable for " + model + ": " + strings.Join(o.trail, " > ")
	if o.credErr != nil {
		msg += " (" + o.credErr.Error() + ")"
	}
	return msg
}

// pass tries each candidate once, failing over on retryable answers.
func (s *Server) pass(r *http.Request, st *state, reqModel, model string, candidates []string,
	body []byte) (out outcome) {
	order := s.health.Order(model, candidates)
	for i, name := range order {
		last := i == len(order)-1
		var resp *http.Response
		var err error
		if last {
			resp, out.rateWaited, err = s.sendRateLimited(r, st, name, reqModel, model, body)
		} else {
			resp, err = s.sendOne(r, st, name, body, false)
		}
		var cerr credentialError
		switch {
		case err == nil:
		case r.Context().Err() != nil:
			return out
		case errors.As(err, &cerr):
			// The cooldown only moves this provider behind the others, so its
			// failing helper is not run again for every request meanwhile.
			s.health.Mark(name, model, st.cfg.Failover.Cooldown, "credential: "+err.Error())
			out.trail = append(out.trail, name+"(credential)")
			out.credErr = fmt.Errorf("provider %s: %w", name, err)
			s.log.Warn("credential unavailable", "model", reqModel, "provider", name, "err", err, "last", last)
			continue
		default:
			s.health.Mark(name, model, st.cfg.Failover.Cooldown, "network: "+err.Error())
			out.trail = append(out.trail, name+"(network)")
			out.offline = true
			s.log.Warn("upstream unreachable", "model", reqModel, "provider", name, "err", err, "last", last)
			continue
		}

		out.answered = true
		// Only the last candidate confirms "no provider supports count_tokens":
		// a 404 from an earlier failover target may be legitimate miss → keep it
		// in the failover pool instead of poisoning the cache.
		if resp.StatusCode == http.StatusNotFound && isCountTokensPath(r.URL.Path) && last {
			s.noCountTokens.mark(name)
		}
		kind := failNone
		var said, rl string
		if resp.StatusCode >= 400 {
			if resp.StatusCode == http.StatusTooManyRequests {
				rl = rateLimitHeaderSummary(resp.Header)
			}
			if peek, perr := peekBody(resp); perr != nil {
				kind = failTransient // body unreadable: treat like a dropped connection
			} else {
				kind = classify(resp.StatusCode, peek)
				said = errorSnippet(resp, peek)
			}
		}
		switch {
		case kind == failNone && resp.StatusCode < 400:
			s.health.OK(name, model)
		case kind != failNone:
			s.cool(st, name, model, kind, resp)
			out.trail = append(out.trail, fmt.Sprintf("%s(%d %s)", name, resp.StatusCode, kind))
			if !last {
				attrs := []any{"model", reqModel, "from", name, "to", order[i+1],
					"status", resp.StatusCode, "reason", kind, "error", said}
				if rl != "" {
					attrs = append(attrs, "ratelimit", rl)
				}
				s.log.Warn("failover", attrs...)
				resp.Body.Close()
				continue
			}
		}
		out.resp, out.name, out.errBody, out.failKind, out.rateLimit = resp, name, said, kind, rl
		return out
	}
	return out
}

func (s *Server) sendOne(r *http.Request, st *state, name string, body []byte, retryGateway bool) (*http.Response, error) {
	resp, err := s.attemptRetrying(r, st, st.providers[name], body, retryGateway)
	if err == nil {
		resp, err = s.waitOutConcurrency(r, st, name, body, resp)
	}
	return resp, err
}

// sendRateLimited sends to the last candidate and, if it answers with a
// rate-limit 429 (such as TPM/RPM exceeded), waits out the shared (provider,
// model) gate up to failover.rate_limit_wait before relaying the 429. Waiting
// closes the previous body first so the provider's concurrency slot is freed
// for other models on the same gateway.
func (s *Server) sendRateLimited(r *http.Request, st *state, name, reqModel, model string,
	body []byte) (*http.Response, time.Duration, error) {
	budget := *st.cfg.Failover.RateLimitWait
	if budget <= 0 {
		resp, err := s.sendOne(r, st, name, body, true)
		return resp, 0, err
	}
	gate := s.rates.get(name, model)
	deadline := time.Now().Add(budget)
	var waited time.Duration
	var cached *http.Response
	logged := false

	for n := 0; ; n++ {
		releaseProbe, w, err := gate.wait(r.Context(), deadline)
		waited += w
		if err != nil {
			if errors.Is(err, errRateWaitBudget) && cached != nil {
				return cached, waited, nil
			}
			if !errors.Is(err, errRateWaitBudget) {
				return nil, waited, err
			}
			// Never tried yet and the gate's backoff exceeds our budget: try once
			// rather than returning nothing.
			releaseProbe = func() {}
		}

		sentAt := time.Now()
		resp, err := s.sendOne(r, st, name, body, true)
		if err != nil {
			releaseProbe()
			return nil, waited, err
		}
		if resp.StatusCode != http.StatusTooManyRequests {
			gate.clear()
			releaseProbe()
			if n > 0 {
				s.log.Info("rate limit cleared; request succeeded", "provider", name, "model", reqModel,
					"retries", n, "waited", waited.Round(time.Millisecond))
			}
			return resp, waited, nil
		}

		peek, perr := peekBody(resp)
		if perr != nil || classify(resp.StatusCode, peek) != failRateLimit {
			releaseProbe()
			return resp, waited, nil
		}

		nextUntil := gate.record(sentAt, rateLimitReset(resp.Header, time.Now()))
		releaseProbe()

		left := time.Until(deadline)
		if left <= 0 || time.Until(nextUntil) > left {
			return resp, waited, nil
		}
		if !logged {
			logged = true
			s.logRateLimitWait(name, reqModel, budget, time.Until(nextUntil), resp, peek)
		}
		cached = snapshotResponse(resp, peek)
		resp.Body.Close()
	}
}

func (s *Server) logRateLimitWait(name, reqModel string, budget, nextIn time.Duration, resp *http.Response, peek []byte) {
	attrs := []any{"provider", name, "model", reqModel, "max", budget, "next_in", nextIn.Round(time.Millisecond)}
	if rl := rateLimitHeaderSummary(resp.Header); rl != "" {
		attrs = append(attrs, "ratelimit", rl)
	}
	if said := errorSnippet(resp, peek); said != "" {
		attrs = append(attrs, "error", said)
	}
	s.log.Info("provider rate-limited; waiting to retry", attrs...)
}

// snapshotResponse clones a 429 response with its peeked body so the real body
// (and its provider concurrency slot) can be closed before sleeping. The copy
// carries Header and Trailer only; a 429 error answer never has a stream or
// Request body to preserve, so those fields are left nil.
func snapshotResponse(resp *http.Response, peek []byte) *http.Response {
	hdr := resp.Header.Clone()
	hdr.Del("Content-Length")
	cp := append([]byte(nil), peek...)
	return &http.Response{
		Status:     resp.Status,
		StatusCode: resp.StatusCode,
		Proto:      resp.Proto,
		ProtoMajor: resp.ProtoMajor,
		ProtoMinor: resp.ProtoMinor,
		Header:     hdr,
		Trailer:    resp.Trailer.Clone(),
		Body:       io.NopCloser(bytes.NewReader(cp)),
	}
}

// concurrencyRetryFor bounds resending on a concurrency 429; concurrencyBackoff
// paces it. Vars for tests.
var (
	concurrencyRetryFor = time.Minute
	concurrencyBackoff  = func(n int) time.Duration {
		return min(500*time.Millisecond<<min(n, 2), 2*time.Second)
	}
)

// waitOutConcurrency resends to the same provider while it answers "too many
// concurrent requests". The relay's own limit should prevent that, so this is
// for callers outside the relay sharing the key. It is not a provider fault:
// no cooldown, no failover.
func (s *Server) waitOutConcurrency(r *http.Request, st *state, name string, body []byte,
	resp *http.Response) (*http.Response, error) {
	start := time.Now()
	for n := 0; resp.StatusCode == http.StatusTooManyRequests; n++ {
		peek, err := peekBody(resp)
		if err != nil || classify(resp.StatusCode, peek) != failConcurrency || time.Since(start) >= concurrencyRetryFor {
			return resp, nil // let the caller classify it as usual
		}
		resp.Body.Close()
		if n == 0 {
			s.log.Info("provider at its concurrency limit; waiting to resend", "provider", name)
		}
		select {
		case <-time.After(concurrencyBackoff(n)):
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		var aerr error
		if resp, aerr = s.attemptRetrying(r, st, st.providers[name], body, false); aerr != nil {
			return nil, aerr
		}
	}
	return resp, nil
}

type readCloser struct {
	io.Reader
	io.Closer
}

const errorSnippetLen = 300

// secretPrefix matches credentials with an obvious prefix (bearer token, sk-
// API key, JWT). urlOrOpaque skips plain HTTP(S) URL paths (stopping at ?/#)
// so documentation links in error bodies survive, while still masking 32+ char
// token-like runs (excluding pure letter/underscore error codes such as
// "ModelAccountTpmRateLimitExceeded").
var (
	secretPrefix = regexp.MustCompile(`(?i)(bearer\s+|sk-|eyJ)[A-Za-z0-9._~+/=-]{8,}`)
	urlOrOpaque  = regexp.MustCompile("https?://[^\\s\"'<>?#,;)]+|[A-Za-z0-9_+/=-]{32,}")
)

func maskSecrets(s string) string {
	s = secretPrefix.ReplaceAllString(s, "${1}***")
	return urlOrOpaque.ReplaceAllStringFunc(s, func(tok string) string {
		if strings.HasPrefix(tok, "http://") || strings.HasPrefix(tok, "https://") {
			return tok
		}
		if i := strings.IndexByte(tok, '='); i > 0 && len(tok)-i-1 >= 32 {
			val := tok[i+1:]
			if strings.ContainsAny(val, "0123456789+/=-") {
				return tok[:i+1] + "***"
			}
			return tok
		}
		if strings.ContainsAny(tok, "0123456789+/=-") {
			return "***"
		}
		return tok
	})
}

func condenseErrorText(peek []byte) string {
	s := strings.Join(strings.Fields(strings.ToValidUTF8(string(peek), "?")), " ")
	s = maskSecrets(s)
	if len(s) <= errorSnippetLen {
		return s
	}
	cut := errorSnippetLen
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}

// errorSnippet condenses an upstream error body for the log: one line, capped
// at errorSnippetLen bytes, anything shaped like a credential masked. Without
// it a 4xx/5xx is logged as a bare status, and why the gateway refused is
// gone once the client has dropped the response. Compressed bodies are skipped.
func errorSnippet(resp *http.Response, peek []byte) string {
	if resp.Header.Get("Content-Encoding") != "" {
		return ""
	}
	return condenseErrorText(peek)
}

func (s *Server) cool(st *state, provider, model string, kind failKind, resp *http.Response) {
	var d time.Duration
	switch kind {
	case failQuota:
		d = st.cfg.Failover.QuotaCooldown
	case failTransient, failRateLimit:
		d = st.cfg.Failover.Cooldown
	default:
		return
	}
	if ra := rateLimitReset(resp.Header, time.Now()); ra > d {
		d = ra
	}
	s.health.Mark(provider, model, d, fmt.Sprintf("%s (HTTP %d)", kind, resp.StatusCode))
}

// retryBackoff is the pause before the n-th same-provider connection retry;
// gatewayRetryBackoff paces same-provider retries on transient 502/503/504/529.
// Vars for tests.
var (
	retryBackoff        = func(n int) time.Duration { return time.Duration(n) * 300 * time.Millisecond }
	gatewayRetryBackoff = func(n int) time.Duration {
		return min(time.Second<<min(n, 2), 4*time.Second)
	}
	gatewayRetrySlowCutoff = 30 * time.Second
)

// attemptRetrying retries the same provider on connection-level errors (no
// response at all) before the caller fails over, on a different lane when
// there is one. When retryGateway is set (the last candidate), fast transient
// gateway answers (502/503/504/529) are retried the same way so a Cloudflare
// blip or Envoy upstream reset does not leak to the client.
func (s *Server) attemptRetrying(r *http.Request, st *state, p *provider, body []byte,
	retryGateway bool) (*http.Response, error) {
	retries := *st.cfg.Network.Retries
	var used, failed *lane
	pick := func() *lane {
		used = s.laneFor(p, failed)
		return used
	}
	for n := 0; ; n++ {
		used = nil
		started := time.Now()
		resp, err := s.attempt(r, pick, p, body)
		var cerr credentialError
		if n >= retries || r.Context().Err() != nil || errors.As(err, &cerr) {
			return resp, err
		}
		var wait time.Duration
		switch {
		case err != nil:
			wait = retryBackoff(n + 1)
			attrs := []any{"provider", p.cfg.Name, "retry", n + 1, "of", retries, "err", err}
			if used != nil { // nil: the request failed before it was put on a lane
				failed = used
				attrs = append(attrs, "lane", failed.id)
			}
			s.log.Warn("connection error; retrying same provider", attrs...)
		case retryGateway && isTransientGatewayStatus(resp.StatusCode) && time.Since(started) < gatewayRetrySlowCutoff:
			ra := retryAfter(resp.Header, time.Now())
			if ra > maxGatewayRetryAfter {
				return resp, nil
			}
			wait = gatewayRetryBackoff(n)
			if ra > 0 {
				wait = ra
			}
			attrs := []any{"provider", p.cfg.Name, "status", resp.StatusCode, "retry", n + 1, "of", retries}
			if used != nil {
				failed = used
				attrs = append(attrs, "lane", failed.id)
			}
			s.log.Warn("transient upstream status; retrying same provider", attrs...)
			resp.Body.Close() // release the provider slot while waiting
		default:
			return resp, nil
		}
		select {
		case <-time.After(wait):
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}
}

// writeRetryable answers in a way Claude Code and Codex treat as "try again"
// (5xx + Retry-After + x-should-retry) instead of a hard failure.
func writeRetryable(w http.ResponseWriter, msg string) {
	w.Header().Set("Retry-After", "3")
	w.Header().Set("X-Should-Retry", "true")
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{
		"type":  "error",
		"error": map[string]string{"type": "api_error", "message": msg},
	})
}

// attempt sends to one provider. Recoverable rejections are retried on the same
// provider: an expired helper token, and foreign thinking signatures.
func (s *Server) attempt(r *http.Request, pick lanePicker, p *provider, body []byte) (*http.Response, error) {
	resp, err := s.sendRefreshing(r, pick, p, body)
	if err == nil && resp.StatusCode == http.StatusBadRequest && strings.HasSuffix(r.URL.Path, "/messages") {
		resp, err = s.retrySanitized(r, pick, p, body, resp)
	}
	if err != nil || resp.StatusCode >= 300 {
		return resp, err
	}
	// Nothing reaches the client until the first byte is here, so a connection
	// lost before it is still an ordinary retryable attempt error.
	if err := awaitFirstByte(resp); err != nil {
		resp.Body.Close()
		return nil, fmt.Errorf("upstream connection lost before the first byte: %w", err)
	}
	return resp, nil
}

// awaitFirstByte blocks until the body yields data (or a clean empty end) and
// puts what it read back in front of the body.
func awaitFirstByte(resp *http.Response) error {
	buf := make([]byte, 32<<10)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 || errors.Is(err, io.EOF) {
			resp.Body = readCloser{io.MultiReader(bytes.NewReader(buf[:n]), resp.Body), resp.Body}
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// sendRefreshing refreshes a helper token once on 401; helper tokens can
// expire upstream before our TTL does.
func (s *Server) sendRefreshing(r *http.Request, pick lanePicker, p *provider, body []byte) (*http.Response, error) {
	resp, err := s.send(r.Context(), pick, p, r.Method, r.URL.RequestURI(), r.Header, body, false)
	if err == nil && resp.StatusCode == http.StatusUnauthorized && p.cred.Refreshable() {
		resp.Body.Close()
		resp, err = s.send(r.Context(), pick, p, r.Method, r.URL.RequestURI(), r.Header, body, true)
	}
	return resp, err
}

// relay streams the committed response to the client.
func (s *Server) relay(w http.ResponseWriter, r *http.Request, st *state, out outcome, model string, start time.Time) {
	resp, name, trail := out.resp, out.name, out.trail
	defer resp.Body.Close()
	messages := isMessagesStream(r, resp)
	writeRelayHeaders(w, resp, name, trail, messages, out.failKind)

	coolOnce := false
	cool := func() {
		// let the client's own retry land on the next provider
		if !coolOnce {
			coolOnce = true
			s.health.Mark(name, NormalizeModel(model), st.cfg.Failover.Cooldown, "stream error event")
		}
	}

	attrs := []any{"path", r.URL.Path, "model", model, "provider", name, "lane", resp.Header.Get("X-Relay-Lane"),
		"status", resp.StatusCode}
	if len(trail) > 0 {
		attrs = append(attrs, "failover", strings.Join(trail, " > "))
	}
	if out.rateWaited > 0 {
		attrs = append(attrs, "rate_waited", out.rateWaited.Round(time.Millisecond))
	}
	if out.rateLimit != "" {
		attrs = append(attrs, "ratelimit", out.rateLimit)
	}
	if out.errBody != "" {
		attrs = append(attrs, "error", out.errBody)
	}
	var err error
	var u tokenUsage
	if messages {
		err = relayMessagesSSE(w, resp.Body, cool, &u)
	} else {
		var reply []byte
		keep := isMessagesJSON(r, resp)
		err = stream(w, resp.Body, func(b []byte) {
			if keep {
				if len(reply)+len(b) > maxUsageBody {
					keep, reply = false, nil
				} else {
					reply = append(reply, b...)
				}
			}
			if bytes.Contains(b, []byte("event: error")) && streamErrRe.Match(b) {
				cool()
			}
		})
		if keep && err == nil {
			u.addJSON(reply)
		}
	}
	attrs = append(attrs, "ms", time.Since(start).Milliseconds())
	attrs = append(attrs, u.attrs()...)
	s.logRelayEnd(r, err, messages, attrs)
}

// writeRelayHeaders sends the upstream's status and headers plus the relay's own.
func writeRelayHeaders(w http.ResponseWriter, resp *http.Response, name string, trail []string, messages bool, kind failKind) {
	copyHeaders(w.Header(), resp.Header)
	if messages {
		w.Header().Del("Content-Length") // the relay may reorder or drop events
	}
	switch {
	case resp.StatusCode == statusOriginTimeout || isTransientGatewayStatus(resp.StatusCode):
		// Cloudflare's 524 (and some 502/503/529s) carry a Retry-After above
		// Claude Code's 60s cutoff (tengu_api_retry_after_too_long), turning a
		// transient failure into a final error. Strip long Retry-Afters and
		// mark the answer retryable.
		if resp.StatusCode == statusOriginTimeout || retryAfter(resp.Header, time.Now()) > clientMaxRetryAfter {
			w.Header().Del("Retry-After")
		}
		w.Header().Set("X-Should-Retry", "true")
	case kind == failRateLimit:
		// Ensure a relayed rate-limit 429 stays retryable by the client and
		// never carries a Retry-After above Claude Code's 60s cutoff (or none
		// at all, which wastes early retries in a 1-5s burst). Quota 429s are
		// left untouched.
		w.Header().Set("X-Should-Retry", "true")
		if ra := retryAfter(resp.Header, time.Now()); ra == 0 || ra > clientMaxRetryAfter {
			w.Header().Set("Retry-After", rateLimitClientRetryAfter)
		}
	}
	w.Header().Set("X-Relay-Provider", name)
	if len(trail) > 0 {
		w.Header().Set("X-Relay-Failover", strings.Join(append(trail, name), " > "))
	}
	w.WriteHeader(resp.StatusCode)
}

// logRelayEnd logs how a relayed response ended and, for a broken non-Messages
// stream, aborts the client connection.
func (s *Server) logRelayEnd(r *http.Request, err error, messages bool, attrs []any) {
	var cw clientWriteError
	switch {
	case err == nil:
		s.log.Info("proxied", attrs...)
	case r.Context().Err() != nil || errors.As(err, &cw):
		// Codex hangs up right after response.completed; that is a normal end.
		s.log.Info("proxied", append(attrs, "client_closed", true)...)
	case messages:
		// No completed block was delivered (see sse.go): ending cleanly makes
		// Claude Code re-ask without streaming instead of showing an error.
		s.log.Warn("upstream lost mid-stream; ended early so the client re-asks without streaming",
			append(attrs, "err", err)...)
	default:
		// Other clients (Codex) retry a broken stream but would accept a clean
		// end as a complete answer, so make the break visible.
		s.log.Warn("upstream lost mid-stream; aborting client connection so it retries", append(attrs, "err", err)...)
		panic(http.ErrAbortHandler) // net/http closes the connection without a clean end
	}
}

// send issues one upstream request with the provider's credential swapped in
// for whatever the client presented. The lane is picked only once the request
// holds a provider slot: it may have queued for minutes, and the lane that was
// best when it arrived can have stalled or filled up since. The lane counts
// the request as in flight until the response body is closed.
func (s *Server) send(ctx context.Context, pick lanePicker, p *provider, method, uri string, h http.Header, body []byte, refresh bool) (*http.Response, error) {
	token, err := p.cred.Get(ctx, refresh)
	if err != nil {
		return nil, credentialError{err}
	}
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.cfg.BaseURL+uri, rd)
	if err != nil {
		return nil, err
	}
	req.Header = h.Clone()
	removeHop(req.Header)
	req.Header.Del("Authorization")
	req.Header.Del("X-Api-Key")
	req.Header.Del("Content-Length")
	if method == http.MethodPost && strings.HasSuffix(strings.SplitN(uri, "?", 2)[0], "/messages") {
		// The relay must read Messages streams event by event (sse.go);
		// some gateways gzip SSE when allowed to. Loopback needs no compression.
		req.Header.Set("Accept-Encoding", "identity")
	}
	if p.cfg.Auth.Header == "x-api-key" {
		req.Header.Set("X-Api-Key", token)
	} else {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	release, err := s.takeSlot(ctx, p)
	if err != nil {
		return nil, err
	}
	l := pick()
	s.activity.touch(laneKey(p.cfg.Name, l.id))
	l.begin()
	resp, err := l.client.Do(req)
	if err != nil {
		l.inflight.Add(-1)
		release()
		return nil, err
	}
	s.lastUpstreamOK.Store(time.Now().UnixNano())
	s.outageSince.Store(0) // any HTTP answer means the network is back
	resp.Body = &laneBody{ReadCloser: resp.Body, l: l, release: release}
	resp.Header.Set("X-Relay-Lane", strconv.Itoa(l.id))
	return resp, nil
}

// clientWriteError marks a failure writing to the client, as opposed to
// reading from the upstream.
type clientWriteError struct{ error }

// credentialError marks a failure to obtain a provider's credential (an
// expired login, a failing helper), as opposed to reaching the provider.
// Resending or waiting out a network outage does not cure it.
type credentialError struct{ error }

func (e credentialError) Unwrap() error { return e.error }

// stream copies the upstream body, flushing every read so SSE events are not
// held back in buffers.
func stream(w http.ResponseWriter, body io.Reader, onChunk func([]byte)) error {
	rc := http.NewResponseController(w)
	buf := make([]byte, 32<<10)
	for {
		n, rerr := body.Read(buf)
		if n > 0 {
			onChunk(buf[:n])
			if _, err := w.Write(buf[:n]); err != nil {
				return clientWriteError{err}
			}
			if err := rc.Flush(); err != nil {
				return clientWriteError{err}
			}
		}
		if errors.Is(rerr, io.EOF) {
			return nil
		}
		if rerr != nil {
			return rerr
		}
	}
}

func removeHop(h http.Header) {
	for _, f := range strings.Split(h.Get("Connection"), ",") {
		if f = strings.TrimSpace(f); f != "" {
			h.Del(f)
		}
	}
	for _, k := range hopHeaders {
		h.Del(k)
	}
}

func copyHeaders(dst, src http.Header) {
	for k, vs := range src {
		dst[k] = append([]string(nil), vs...)
	}
	removeHop(dst)
}
