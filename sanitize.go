package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
)

// anthropicSig matches thinking signatures issued by Anthropic models (long
// base64). Other vendors' signatures, e.g. kimi's 32-char hex, do not match.
var anthropicSig = regexp.MustCompile(`^[A-Za-z0-9+/]{200,}={0,2}$`)

// retrySanitized handles recoverable Anthropic Messages 400s on the same
// provider without touching normal traffic:
//  1. A Claude model rejecting a thinking block signed by another vendor
//     (pass 1 drops only foreign thinking; pass 2 drops all thinking).
//  2. A model rejecting forced tool_choice ("tool" / "any"), either because
//     thinking is enabled or because the model only supports "auto".
func (s *Server) retrySanitized(r *http.Request, pick lanePicker, p *provider, body []byte, resp *http.Response) (*http.Response, error) {
	var err error
	resp, body, err = s.retryThinkingSanitized(r, pick, p, body, resp)
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		return resp, err
	}
	return s.retryToolChoiceSanitized(r, pick, p, body, resp)
}

func (s *Server) retryThinkingSanitized(r *http.Request, pick lanePicker, p *provider, body []byte,
	resp *http.Response) (*http.Response, []byte, error) {
	for _, foreignOnly := range []bool{true, false} {
		peek, err := peekBody(resp)
		if err != nil {
			resp.Body.Close()
			return nil, body, err
		}
		if !signatureRejected(peek) {
			return resp, body, nil
		}
		clean, n, err := stripThinking(body, foreignOnly)
		if err != nil {
			s.log.Warn("cannot sanitize thinking blocks", "provider", p.cfg.Name, "err", err)
			return resp, body, nil
		}
		if n == 0 {
			continue
		}
		resp.Body.Close()
		s.log.Warn("thinking signature rejected; retrying without those blocks",
			"provider", p.cfg.Name, "removed", n, "foreign_only", foreignOnly)
		body = clean
		if resp, err = s.sendRefreshing(r, pick, p, body); err != nil {
			return nil, body, err
		}
		if resp.StatusCode != http.StatusBadRequest {
			return resp, body, nil
		}
	}
	return resp, body, nil
}

func (s *Server) retryToolChoiceSanitized(r *http.Request, pick lanePicker, p *provider, body []byte,
	resp *http.Response) (*http.Response, error) {
	peek, err := peekBody(resp)
	if err != nil {
		resp.Body.Close()
		return nil, err
	}
	if !toolChoiceRejected(peek) {
		return resp, nil
	}
	// If thinking conflicts with forced tool_choice, drop thinking first so
	// the client's forced tool_choice survives intact.
	if bytes.Contains(bytes.ToLower(peek), []byte("thinking")) {
		if clean, ok := stripTopField(body, "thinking"); ok {
			resp.Body.Close()
			s.log.Warn("thinking conflicts with tool_choice; retrying without thinking", "provider", p.cfg.Name)
			body = clean
			if resp, err = s.sendRefreshing(r, pick, p, body); err != nil || resp.StatusCode != http.StatusBadRequest {
				return resp, err
			}
			if peek, err = peekBody(resp); err != nil {
				resp.Body.Close()
				return nil, err
			}
			if !toolChoiceRejected(peek) {
				return resp, nil
			}
		}
	}
	clean, was, ok := downgradeToolChoice(body)
	if !ok {
		return resp, nil
	}
	resp.Body.Close()
	s.log.Warn("tool_choice rejected; retrying with tool_choice=auto", "provider", p.cfg.Name, "was", was)
	return s.sendRefreshing(r, pick, p, clean)
}

func signatureRejected(body []byte) bool {
	lower := bytes.ToLower(body)
	if bytes.Contains(lower, []byte("thought_signature")) {
		return true
	}
	if !bytes.Contains(lower, []byte("thinking")) {
		return false
	}
	return bytes.Contains(lower, []byte("signature")) ||
		bytes.Contains(lower, []byte("redacted_thinking")) ||
		bytes.Contains(lower, []byte("cannot be modified"))
}

func toolChoiceRejected(body []byte) bool {
	lower := bytes.ToLower(body)
	if !bytes.Contains(lower, []byte("tool_choice")) {
		return false
	}
	return bytes.Contains(lower, []byte("not supported")) ||
		bytes.Contains(lower, []byte("may not be enabled")) ||
		bytes.Contains(lower, []byte("not allowed")) ||
		bytes.Contains(lower, []byte("incompatible"))
}

func stripTopField(body []byte, field string) ([]byte, bool) {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return nil, false
	}
	if _, ok := top[field]; !ok {
		return nil, false
	}
	delete(top, field)
	out, err := json.Marshal(top)
	if err != nil {
		return nil, false
	}
	return out, true
}

// downgradeToolChoice rewrites tool_choice of type "tool" or "any" to "auto".
func downgradeToolChoice(body []byte) ([]byte, string, bool) {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return nil, "", false
	}
	raw, ok := top["tool_choice"]
	if !ok {
		return nil, "", false
	}
	var tc struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &tc) != nil || (tc.Type != "tool" && tc.Type != "any") {
		return nil, "", false
	}
	top["tool_choice"] = json.RawMessage(`{"type":"auto"}`)
	out, err := json.Marshal(top)
	if err != nil {
		return nil, "", false
	}
	return out, tc.Type, true
}

// peekBody reads up to maxErrorPeek bytes and puts them back in front of the body.
func peekBody(resp *http.Response) ([]byte, error) {
	peek, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorPeek))
	if err != nil {
		return nil, err
	}
	resp.Body = readCloser{io.MultiReader(bytes.NewReader(peek), resp.Body), resp.Body}
	return peek, nil
}

// stripThinking removes thinking blocks from assistant messages of an
// Anthropic Messages body. With foreignOnly it keeps Anthropic-signed thinking
// and every redacted_thinking block. Fields it does not touch are carried over
// as raw JSON. An assistant turn left with no content is removed.
func stripThinking(body []byte, foreignOnly bool) ([]byte, int, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return nil, 0, err
	}
	raw, ok := top["messages"]
	if !ok {
		return nil, 0, errors.New("body has no messages")
	}
	var msgs []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, 0, err
	}

	removed := 0
	droppedAssistant := false
	out := make([]map[string]json.RawMessage, 0, len(msgs))
	for _, m := range msgs {
		keep, n, err := stripMessage(m, foreignOnly)
		if err != nil {
			return nil, 0, err
		}
		removed += n
		if !keep {
			droppedAssistant = true
			continue
		}
		if droppedAssistant && len(out) > 0 && isUserMessage(out[len(out)-1]) && isUserMessage(m) {
			if merged, ok := mergeUserMessages(out[len(out)-1], m); ok {
				out[len(out)-1] = merged
				droppedAssistant = false
				continue
			}
		}
		droppedAssistant = false
		out = append(out, m)
	}
	if removed == 0 {
		return body, 0, nil
	}

	enc, err := json.Marshal(out)
	if err != nil {
		return nil, 0, err
	}
	top["messages"] = enc
	clean, err := json.Marshal(top)
	return clean, removed, err
}

func isUserMessage(m map[string]json.RawMessage) bool {
	var role string
	return json.Unmarshal(m["role"], &role) == nil && role == "user"
}

func contentAsBlocks(raw json.RawMessage) ([]json.RawMessage, bool) {
	var blocks []json.RawMessage
	if json.Unmarshal(raw, &blocks) == nil {
		return blocks, true
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		b, err := json.Marshal(struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}{Type: "text", Text: text})
		if err == nil {
			return []json.RawMessage{b}, true
		}
	}
	return nil, false
}

// mergeUserMessages joins two user turns that became adjacent only because a
// thinking-only assistant turn between them was dropped.
func mergeUserMessages(prev, cur map[string]json.RawMessage) (map[string]json.RawMessage, bool) {
	a, ok1 := contentAsBlocks(prev["content"])
	b, ok2 := contentAsBlocks(cur["content"])
	if !ok1 || !ok2 {
		return nil, false
	}
	enc, err := json.Marshal(append(a, b...))
	if err != nil {
		return nil, false
	}
	prev["content"] = enc
	return prev, true
}

// stripMessage removes dropped thinking blocks from one message in place. It
// reports whether the message stays and how many blocks it lost.
func stripMessage(m map[string]json.RawMessage, foreignOnly bool) (bool, int, error) {
	var role string
	var blocks []json.RawMessage
	// plain-string content has no thinking blocks
	if json.Unmarshal(m["role"], &role) != nil || role != "assistant" ||
		json.Unmarshal(m["content"], &blocks) != nil {
		return true, 0, nil
	}
	kept := make([]json.RawMessage, 0, len(blocks))
	for _, b := range blocks {
		var head struct {
			Type      string `json:"type"`
			Signature string `json:"signature"`
		}
		if json.Unmarshal(b, &head) == nil && dropThinking(head.Type, head.Signature, foreignOnly) {
			continue
		}
		kept = append(kept, b)
	}
	removed := len(blocks) - len(kept)
	switch {
	case removed == 0:
		return true, 0, nil
	case len(kept) == 0:
		// A thinking-only turn: drop it. The API merges the neighbouring
		// same-role turns, and empty content would be rejected anyway.
		return false, removed, nil
	}
	content, err := json.Marshal(kept)
	if err != nil {
		return false, 0, err
	}
	m["content"] = content
	return true, removed, nil
}

func dropThinking(typ, signature string, foreignOnly bool) bool {
	switch typ {
	case "thinking":
		return !foreignOnly || !anthropicSig.MatchString(signature)
	case "redacted_thinking":
		return !foreignOnly
	}
	return false
}
