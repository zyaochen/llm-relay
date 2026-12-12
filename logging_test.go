package main

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestErrorSnippet(t *testing.T) {
	plain := &http.Response{Header: http.Header{}}
	for _, tc := range []struct{ body, want string }{
		{"{\"error\":{\n  \"message\": \"model  overloaded\"}}", `{"error":{ "message": "model overloaded"}}`},
		{`bad key: Bearer abc.DEF-123456 (sk-live_0123456789)`, `bad key: Bearer *** (sk-***)`},
		{`token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig rejected`, `token eyJ*** rejected`},
		{`key 0123456789abcdef0123456789abcdef is over quota`, `key *** is over quota`},
		{`token AAAA+BBBB/CCCC=DDDD-EEEE-FFFF-GGGG rejected`, `token *** rejected`},
		{`{"code":"ModelAccountTpmRateLimitExceeded","type":"TooManyRequests"}`, `{"code":"ModelAccountTpmRateLimitExceeded","type":"TooManyRequests"}`},
		{`{"code":"MODEL_ACCOUNT_TPM_RATE_LIMIT_EXCEEDED"}`, `{"code":"MODEL_ACCOUNT_TPM_RATE_LIMIT_EXCEEDED"}`},
		{`{"type":"https://developers.cloudflare.com/support/troubleshooting/http-status-codes/cloudflare-5xx-errors/error-502/"}`, `{"type":"https://developers.cloudflare.com/support/troubleshooting/http-status-codes/cloudflare-5xx-errors/error-502/"}`},
		{`url https://api.example.com/v1/messages?key=` + `0123-4567-89ab-cdef-0123-4567-89ab-cdef failed`, `url https://api.example.com/v1/messages?key=*** failed`},
		{`request req_011CSHoEeqs5C35K2UUqR7Fy failed`, `request req_011CSHoEeqs5C35K2UUqR7Fy failed`},
		{"", ""},
	} {
		if got := errorSnippet(plain, []byte(tc.body)); got != tc.want {
			t.Errorf("errorSnippet(%q) = %q, want %q", tc.body, got, tc.want)
		}
	}

	long := errorSnippet(plain, []byte(strings.Repeat("错误 ", 200)))
	if len(long) > errorSnippetLen+3 || !strings.HasSuffix(long, "...") || !utf8.ValidString(long) {
		t.Errorf("a long body must be cut on a rune boundary: %d bytes, %q", len(long), long)
	}
	gz := &http.Response{Header: http.Header{"Content-Encoding": {"gzip"}}}
	if got := errorSnippet(gz, []byte{0x1f, 0x8b, 8, 0}); got != "" {
		t.Errorf("a compressed body must not be logged, got %q", got)
	}
}

// loggedRelay runs a relay over the given config and captures its log.
func loggedRelay(t *testing.T, config string) (*httptest.Server, *syncBuffer) {
	t.Helper()
	t.Setenv("RELAY_TOKEN", "tok")
	logs := &syncBuffer{}
	srv, err := NewServer(writeConfig(t, config), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	relay := httptest.NewServer(srv)
	t.Cleanup(relay.Close)
	return relay, logs
}

// logLines parses every captured line carrying msg.
func logLines(t *testing.T, logs *syncBuffer, msg string) []map[string]string {
	t.Helper()
	var out []map[string]string
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		kv, err := parseLogLine(line)
		if err != nil {
			t.Fatalf("unparsable log line %q: %v", line, err)
		}
		if kv["msg"] == msg {
			out = append(out, kv)
		}
	}
	return out
}

// What an upstream said in an error answer goes to the log, with anything
// shaped like a credential masked: on the final answer and on a failover.
func TestUpstreamErrorBodyIsLogged(t *testing.T) {
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":{"message":"upstream exploded for Bearer abcdefgh12345678"}}`)
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"max_tokens: must be positive"}}`)
	}))
	defer b.Close()
	relay, logs := loggedRelay(t, fmt.Sprintf(`
providers:
  - {name: a, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}
  - {name: b, base_url: %s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}
network: {retries: 0, keep_warm: 0s}
`, a.URL, b.URL))

	status, body := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m"}`))
	if status != 400 || !strings.Contains(body, "max_tokens") {
		t.Fatalf("the client must still get b's answer untouched: %d %s", status, body)
	}
	if !waitUntil(2*time.Second, func() bool { return logs.count("msg=proxied") == 1 }) {
		t.Fatalf("no proxied line:\n%s", logs.String())
	}
	failover := logLines(t, logs, "failover")
	if len(failover) != 1 || failover[0]["error"] != `{"error":{"message":"upstream exploded for Bearer ***"}}` {
		t.Errorf("failover line should carry a's masked error: %v", failover)
	}
	proxied := logLines(t, logs, "proxied")
	if proxied[0]["status"] != "400" || proxied[0]["error"] != `{"error":{"message":"max_tokens: must be positive"}}` {
		t.Errorf("proxied line should carry b's error: %v", proxied[0])
	}
	if strings.Contains(logs.String(), "abcdefgh12345678") {
		t.Errorf("a credential reached the log:\n%s", logs.String())
	}
}

// Requests the relay answers itself never reach a provider, so each needs its
// own log line.
func TestRelayOwnAnswersAreLogged(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "client.key")
	writeFile(t, keyFile, clientKey+"\n")
	relay, logs := loggedRelay(t, fmt.Sprintf("client_key_file: %s\n"+
		"providers: [{name: a, base_url: http://%s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]\n",
		keyFile, freeAddr(t)))
	for _, tc := range []struct {
		method, path, key, body string
		status                  int
		reason, model           string
	}{
		{"POST", "/v1/messages", "wrong-key-value", `{"model":"m"}`, 401, "missing or wrong client key", ""},
		{"DELETE", "/v1/messages", clientKey, "", 404, "unsupported DELETE /v1/messages", ""},
		{"POST", "/v1/messages", clientKey, "not json", 400, "body is not JSON", ""},
		{"POST", "/v1/messages", clientKey, `{"model":"who-knows"}`, 400, "no provider for the model", "who-knows"},
	} {
		req, err := http.NewRequest(tc.method, relay.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tc.key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		lines := logLines(t, logs, "not proxied")
		if resp.StatusCode != tc.status || len(lines) == 0 {
			t.Fatalf("%s %s: status %d, lines %v", tc.method, tc.path, resp.StatusCode, lines)
		}
		last := lines[len(lines)-1]
		if last["status"] != fmt.Sprint(tc.status) || last["reason"] != tc.reason || last["model"] != tc.model ||
			last["path"] != tc.path || last["method"] != tc.method {
			t.Errorf("%s %s (%d): logged %v", tc.method, tc.path, tc.status, last)
		}
	}
	if strings.Contains(logs.String(), "wrong-key-value") {
		t.Errorf("the client's key reached the log:\n%s", logs.String())
	}
}

func TestUnansweredRequestIsLoggedAndCountedByStats(t *testing.T) {
	fastOutage(t)
	relay, logs := loggedRelay(t, fmt.Sprintf(
		"providers: [{name: a, base_url: http://%s, auth: {env: RELAY_TOKEN}, discover: false, models: [m]}]\n"+
			"network: {retries: 0, keep_warm: 0s, outage_wait: 0s}\n", freeAddr(t)))
	if status, _ := postBody(t, relay.URL+"/v1/messages", []byte(`{"model":"m"}`)); status != 503 {
		t.Fatalf("status %d", status)
	}
	lines := logLines(t, logs, "not proxied")
	if len(lines) != 1 || lines[0]["status"] != "503" || lines[0]["model"] != "m" ||
		!strings.Contains(lines[0]["reason"], "a(network)") {
		t.Fatalf("an unanswered request must be logged: %v", lines)
	}
	agg := newStatsAgg()
	agg.add(lines[0])
	if m := agg.models["m"]; m == nil || m.failed != 1 || agg.notProxied[503] != 1 {
		t.Errorf("stats should count it as a failed request for m: %+v %v", m, agg.notProxied)
	}
}

func TestStatsKeepsCountTokensOutOfTheModelTable(t *testing.T) {
	agg := newStatsAgg()
	for _, kv := range []map[string]string{
		{"msg": "proxied", "path": "/v1/messages", "model": "big", "provider": "a", "status": "200", "ms": "1000"},
		{"msg": "proxied", "path": "/v1/messages/count_tokens", "model": "big", "provider": "a", "status": "200", "ms": "5"},
		{"msg": "proxied", "path": "/v1/messages/count_tokens", "model": "big", "provider": "a", "status": "404", "ms": "5"},
		{"msg": "not proxied", "path": "/v1/messages", "status": "401", "reason": "missing or wrong client key"},
		{"msg": "not proxied", "path": "/v1/messages", "status": "400", "reason": "no provider for the model", "model": "typo"},
	} {
		agg.add(kv)
	}
	big := agg.models["big"]
	if big.ok != 1 || big.failed != 0 || len(big.ms) != 1 || agg.countTokens != 2 || agg.countTokensFailed != 1 {
		t.Errorf("count_tokens must not count as model requests: %+v, count_tokens %d/%d", big, agg.countTokens, agg.countTokensFailed)
	}
	if agg.models["typo"] != nil {
		t.Error("a request refused for an unknown model must not add a model row")
	}
	if got := agg.providers["a"].status[404]; got != 1 {
		t.Errorf("the provider's answers still count: 404 x%d", got)
	}
	agg.first, agg.last = time.Now(), time.Now()
	var out bytes.Buffer
	if err := agg.render(&out, time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"count_tokens calls (not in the table above): 2, failed: 1",
		`answered by the relay itself (grep "not proxied"): 400 x1, 401 x1`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("render misses %q:\n%s", want, out.String())
		}
	}
}
