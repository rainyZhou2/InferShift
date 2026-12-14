package routing

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"infershift/internal/gateway"
	"infershift/internal/model"
)

const chatRole = `{"model":"chat-prod","id":"s","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`
const chatText = `{"model":"chat-prod","id":"s","choices":[{"index":0,"delta":{"content":"first"},"finish_reason":null}]}`
const chatStop = `{"model":"chat-prod","id":"s","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
const chatUsage = `{"model":"chat-prod","id":"s","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`
const toolStart = `{"model":"chat-prod","id":"s","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"city\":"}}]},"finish_reason":null}]}`
const toolDelta = `{"model":"chat-prod","id":"s","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"BJ\"}"}}]},"finish_reason":null}]}`
const toolStop = `{"model":"chat-prod","id":"s","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`

func streamingRequest(body string) string {
	return strings.TrimSuffix(body, "}") + `,"stream":true,"stream_options":{"include_usage":true}}`
}
func chatStream(frames ...string) *http.Response {
	out := chatResponse("data: " + strings.Join(frames, "\n\ndata: ") + "\n\n")
	out.Header.Set("Content-Type", "text/event-stream; charset=utf-8")
	return out
}

func TestChatStreamVerifiedTerminalAndUsage(t *testing.T) {
	for _, mode := range []string{"text", "tool", "timeout", "finish"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			p, g, s := chatFixture(t, "vllm", func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/tokenize" {
					return chatTokens(), nil
				}
				calls++
				if mode == "text" {
					return chatStream(chatRole, chatText, chatStop, chatUsage, "[DONE]"), nil
				}
				if mode == "timeout" {
					return nil, context.DeadlineExceeded
				}
				return chatStream(chatRole, toolStart, toolDelta, toolStop, chatUsage, "[DONE]"), nil
			})
			if mode == "finish" {
				p.gate = gateFunc(func(ctx context.Context, e gateway.Event) error {
					if e.Action == "FINISH" {
						return model.Fail(503, "unavailable")
					}
					return g.Handle(ctx, e)
				})
			}
			body := streamingRequest(toolChat)
			if mode == "text" {
				body = streamingRequest(simpleChat)
			}
			w := chatSubmit(p, body)
			out := w.Body.String()
			if mode == "text" || mode == "tool" {
				if w.Code != 200 || !w.Flushed || !strings.HasSuffix(out, "data: [DONE]\n\n") || !strings.Contains(out, chatUsage) || mode == "text" && !strings.Contains(out, chatText) || mode == "tool" && (!strings.Contains(out, toolStart) || !strings.Contains(out, toolDelta)) {
					t.Fatal(w.Code, out)
				}
			} else {
				if strings.Contains(out, "tool_calls") || strings.Contains(out, "[DONE]") {
					t.Fatal("released unconfirmed tool", out)
				}
				rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
				if err != nil || rec.Active != 1 {
					t.Fatal(rec, err)
				}
			}
			if w := chatSubmit(p, body); w.Code != 202 || calls != 1 {
				t.Fatal("replay", w.Code, calls)
			}
		})
	}
}

func TestIncompleteChatStreamNeverReleases(t *testing.T) {
	for name, frames := range map[string][]string{
		"role-only":       {chatRole, chatStop, chatUsage, "[DONE]"},
		"usage-absent":    {chatText, chatStop, "[DONE]"},
		"extra":           {chatText, chatStop, chatText, chatUsage, "[DONE]"},
		"frame-drift":     {chatText, strings.Replace(chatStop, "chat-prod", "wrong", 1), chatUsage, "[DONE]"},
		"version-drift":   {chatText, strings.Replace(chatStop, `"id"`, `"version":"v2","id"`, 1), chatUsage, "[DONE]"},
		"id-drift":        {chatText, strings.Replace(chatStop, `"s"`, `"x"`, 1), chatUsage, "[DONE]"},
		"tool-truncated":  {toolStart, toolStop, chatUsage, "[DONE]"},
		"tool-after-stop": {chatText, chatStop, toolStart, toolDelta, toolStop, chatUsage, "[DONE]"},
		"tool-mismatch":   {strings.Replace(toolStart, "lookup", "untrusted", 1), toolDelta, toolStop, chatUsage, "[DONE]"},
		"tool-not-done":   {toolStart, toolDelta, toolStop, chatUsage},
		"tool-index":      {toolStart, strings.Replace(toolDelta, `"index":0,"function"`, `"index":2,"function"`, 1), toolStop, chatUsage, "[DONE]"},
	} {
		t.Run(name, func(t *testing.T) {
			p, g, s := chatFixture(t, "sglang", func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/tokenize" {
					return chatTokens(), nil
				}
				return chatStream(frames...), nil
			})
			req := simpleChat
			if strings.HasPrefix(name, "tool-") {
				req = toolChat
			}
			w := chatSubmit(p, streamingRequest(req))
			if strings.HasPrefix(frames[0], chatText) && !strings.Contains(w.Body.String(), "first") {
				t.Fatal("valid early chunk was dropped", w.Code, w.Body)
			}
			for _, bad := range []string{"[DONE]", "tool_calls", "wrong", "v2"} {
				if strings.Contains(w.Body.String(), bad) {
					t.Fatal(w.Body)
				}
			}
			rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
			if err != nil || rec.Active != 1 {
				t.Fatal(rec, err)
			}
		})
	}
}
