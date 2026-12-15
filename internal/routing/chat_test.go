package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"infershift/internal/gateway"
	"infershift/internal/model"
)

const chatURL = "/v1/chat/completions"
const simpleChat = `{"model":"chat","messages":[{"role":"user","content":"private-text"}],"max_tokens":8}`
const resultChat = `{"model":"chat-prod","choices":[{"index":0,"message":{"role":"assistant","content":"private-answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`
const toolChat = `{"model":"chat","messages":[{"role":"user","content":"private-text"}],"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}],"tool_choice":"required","max_tokens":8}`
const resultTool = `{"model":"chat-prod","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_AB","type":"function","function":{"name":"lookup","arguments":"{\"city\":\"BJ\"}"}}]},"finish_reason":"tool_calls"}]}`
const tinyPNG = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVQIW2NkYGD4DwABBAEAHnOcQAAAAABJRU5ErkJggg=="

func chatResponse(payload string) *http.Response {
	out := response(payload)
	out.Header.Set("X-Tokenizer-Digest", model.Hash("tokenizer"))
	out.Header.Set("X-Chat-Template-Digest", model.Hash("template"))
	out.Header.Set("X-Model-Version", "v1")
	out.Header.Set("X-Deployment-Revision", "1")
	return out
}
func chatFixture(t testing.TB, engine string, rt roundTrip) (*Plane, *gateway.Gateway, Snapshot) {
	t.Helper()
	p, g, s := regionalFixture(t, rt, false)
	c := p.cfg.Clients[subjectURI]
	c.TokenizerDigest = model.Hash("tokenizer")
	c.Mode = "unified"
	if err := json.Unmarshal([]byte(`{"Chat":true,"Tools":["lookup"],"MaxImages":2}`), &c); err != nil {
		t.Fatal(err)
	}
	p.cfg.Clients[subjectURI] = c
	for i, n := range s.Nodes {
		s.Nodes[i].Engine = engine
		s.Nodes[i].TokenizerDigest = c.TokenizerDigest
		b := p.cfg.Backends[n.ID]
		b.Engine = engine
		b.Aliases = []string{"chat-prod"}
		if err := json.Unmarshal([]byte(fmt.Sprintf(`{"Chat":{"ServedModel":"chat-prod","TemplateDigest":"%s","ContextTokens":128,"Tools":true,"ImageTokens":32}}`, model.Hash("template"))), &b); err != nil {
			t.Fatal(err)
		}
		p.cfg.Backends[n.ID] = b
	}
	if !p.cfg.valid() {
		t.Fatal("invalid chat fixture")
	}
	if err := p.Apply(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	return p, g, s
}
func chatSubmit(p *Plane, body string) *httptest.ResponseRecorder {
	return regionalPost(p, chatURL, "chat-id", body, nil)
}
func chatTokens() *http.Response { return chatResponse(`{"count":3,"tokens":[1,2,3]}`) }

func TestChatAdmissionAndPrivacy(t *testing.T) {
	for _, engine := range []string{"vllm", "sglang"} {
		t.Run(engine, func(t *testing.T) {
			calls := 0
			p, g, s := chatFixture(t, engine, func(r *http.Request) (*http.Response, error) {
				calls++
				raw, err := io.ReadAll(r.Body)
				if err != nil || r.GetBody != nil || r.Header.Get("Authorization") != "" || r.Header.Get("X-Request-ID") != "chat-id" || !strings.Contains(string(raw), `"model":"chat-prod"`) || !strings.Contains(string(raw), "private-text") {
					t.Fatal("engine protocol mismatch")
				}
				if r.URL.Path == "/tokenize" {
					return chatTokens(), nil
				}
				if r.URL.Path != chatURL || r.URL.Host != "east.test" {
					t.Fatal(r.URL)
				}
				return chatResponse(resultChat), nil
			})
			if w := regionalPost(p, chatURL, "chat-id", simpleChat, http.Header{"X-InferShift-Plan": {model.Hash("old")}}); w.Code != 412 || calls != 0 {
				t.Fatal(w.Code, calls)
			}
			if w := chatSubmit(p, simpleChat); w.Code != 200 || !strings.Contains(w.Body.String(), "private-answer") {
				t.Fatal(w.Code, w.Body)
			}
			rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
			if err != nil || rec.Active != 0 {
				t.Fatal(rec, err)
			}
			p.state.Store(nil)
			if w := chatSubmit(p, simpleChat); w.Code != 202 || strings.Contains(w.Body.String(), "private-") || !strings.Contains(w.Body.String(), `"InputTokens":3`) || !strings.Contains(w.Body.String(), "FINISHED") {
				t.Fatal(w.Code, w.Body)
			}
			if w := chatSubmit(p, strings.ReplaceAll(simpleChat, "private-text", "replacement")); w.Code != 409 || calls != 2 {
				t.Fatal(w.Code, calls)
			}
		})
	}
}
func imageChat(url string) string {
	return strings.Replace(simpleChat, `"private-text"`, `[{"type":"text","text":"describe"},{"type":"image_url","image_url":{"url":"`+url+`"}}]`, 1)
}
func TestToolsImagesAndGenerationOptions(t *testing.T) {
	for name, body := range map[string]string{"image": imageChat(tinyPNG), "tools": toolChat, "options": strings.Replace(simpleChat, `"max_tokens":8`, `"max_completion_tokens":8,"temperature":0.25,"top_p":0.9,"n":1`, 1), "history": strings.Replace(simpleChat, `"role":"user","content":"private-text"`, `"role":"user","content":"x"},{"role":"assistant","content":null,"tool_calls":[{"id":"call_A","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":"call_A","content":"BJ"`, 1)} {
		t.Run(name, func(t *testing.T) {
			p, _, _ := chatFixture(t, "sglang", func(r *http.Request) (*http.Response, error) {
				raw, _ := io.ReadAll(r.Body)
				if name == "tools" && !strings.Contains(string(raw), `"lookup"`) || name == "image" && !strings.Contains(string(raw), tinyPNG) {
					t.Fatal("missing tool/image")
				}
				if r.URL.Path == "/tokenize" {
					return chatTokens(), nil
				}
				if name == "tools" {
					return chatResponse(resultTool), nil
				}
				return chatResponse(resultChat), nil
			})
			if w := chatSubmit(p, body); w.Code != 200 || name == "tools" && !strings.Contains(w.Body.String(), "call_AB") {
				t.Fatal(w.Code, w.Body)
			}
			if w := chatSubmit(p, body); name == "image" && !strings.Contains(w.Body.String(), `"InputTokens":35`) {
				t.Fatal("image cost missing", w.Body)
			}
		})
	}
}
func TestBadChatNeverLeavesRegion(t *testing.T) {
	p, _, _ := chatFixture(t, "vllm", func(*http.Request) (*http.Response, error) {
		t.Fatal("sent invalid payload")
		return nil, context.Canceled
	})
	for _, body := range []string{
		imageChat("https://invalid.test/picture"), imageChat("file:///image"), imageChat("data:image/png;base64,AAAA"),
		strings.Replace(toolChat, "lookup", "other", 1), strings.Replace(simpleChat, `"user"`, `"tool"`, 1),
		strings.Replace(simpleChat, `"max_tokens":8`, `"max_tokens":2,"max_tokens":8`, 1),
		strings.Replace(simpleChat, `"max_tokens":8`, `"MAX_TOKENS":2,"max_tokens":8`, 1),
		strings.Replace(simpleChat, `"max_tokens":8`, `"n":2,"max_tokens":8`, 1),
		strings.Replace(simpleChat, `"max_tokens":8`, `"prompt_tokens":1,"max_tokens":8`, 1),
		strings.Replace(simpleChat, `"max_tokens":8`, `"max_completion_tokens":1,"max_tokens":8`, 1),
		strings.Replace(simpleChat, "private-text", strings.Repeat("x", 1<<20), 1),
	} {
		if w := chatSubmit(p, body); w.Code != 400 {
			t.Fatal(w.Code, w.Body)
		}
	}
}
func TestBadChatEvidence(t *testing.T) {
	for _, where := range []string{"token", "engine"} {
		for _, field := range []string{"X-Tokenizer-Digest", "X-Model-Version", "X-Deployment-Revision", "X-Chat-Template-Digest", "count", "model", "alias", "usage", "tool", "duplicate"} {
			if where == "token" && field[0] != 'X' && field != "count" || where == "engine" && field == "count" {
				continue
			}
			t.Run(where+"/"+field, func(t *testing.T) {
				calls := 0
				p, g, s := chatFixture(t, "vllm", func(r *http.Request) (*http.Response, error) {
					calls++
					out := chatResponse(resultChat)
					if r.URL.Path == "/tokenize" {
						out = chatTokens()
						if where == "engine" {
							return out, nil
						}
					}
					switch field {
					case "count":
						out = chatResponse(`{"count":1,"tokens":[1,2]}`)
					case "model":
						out = chatResponse(strings.Replace(resultChat, `"model":"chat-prod",`, "", 1))
					case "alias":
						out = chatResponse(strings.Replace(resultChat, "chat-prod", "chat", 1))
					case "usage":
						out = chatResponse(strings.Replace(resultChat, `"prompt_tokens":3`, `"prompt_tokens":9`, 1))
					case "tool":
						out = chatResponse(resultTool)
					case "duplicate":
						out = chatResponse(strings.Replace(resultChat, `"choices"`, `"choices":[],"choices"`, 1))
					default:
						out.Header.Add(field, "mismatch")
					}
					return out, nil
				})
				if w := chatSubmit(p, simpleChat); w.Code != 502 || strings.Contains(w.Body.String(), "private-") {
					t.Fatal(w.Code, w.Body)
				}
				rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
				if err != nil || where == "token" && (rec.Active != 0 || calls != 1) || where == "engine" && (rec.Active != 1 || calls != 2 || chatSubmit(p, simpleChat).Code != 202) {
					t.Fatal(rec, err, calls)
				}
			})
		}
	}
}

func TestChatPreflightLoopback(t *testing.T) {
	for _, catalog := range []string{"chat-prod", "wrong"} {
		t.Run(catalog, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var reply *http.Response
				switch r.URL.Path {
				case "/health":
					w.WriteHeader(200)
					return
				case "/v1/models":
					reply = chatResponse(fmt.Sprintf(`{"object":"list","data":[{"id":"%s","object":"model"}]}`, catalog))
				case "/tokenize":
					reply = chatTokens()
				case chatURL:
					reply = chatResponse(resultChat)
				default:
					t.Error(r.URL.Path)
					w.WriteHeader(404)
					return
				}
				for k, v := range reply.Header {
					w.Header()[k] = v
				}
				_, _ = io.Copy(w, reply.Body)
			}))
			defer srv.Close()
			p, _, s := chatFixture(t, "sglang", roundTrip(nil))
			p.transport = srv.Client().Transport
			for k, b := range p.cfg.Backends {
				b.URL = srv.URL
				p.cfg.Backends[k] = b
			}
			report, err := p.preflight(&s)
			if err != nil {
				t.Fatal(err)
			}
			err = p.probe(t.Context(), &report, &s)
			if (err == nil) != (catalog == "chat-prod") {
				t.Fatal(catalog, err)
			}
			if err == nil {
				if w := chatSubmit(p, simpleChat); w.Code != 200 {
					t.Fatal(w.Code, w.Body)
				}
			}
		})
	}
}

func TestChatNullTokenAndOversizeImages(t *testing.T) {
	for _, bad := range []bool{true, false} {
		p, _, _ := chatFixture(t, "vllm", func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/tokenize" {
				t.Fatal("admitted unauditable or oversized request")
			}
			if bad {
				return chatResponse(`{"count":1,"tokens":[null]}`), nil
			}
			return chatTokens(), nil
		})
		body := simpleChat
		if !bad {
			first := `{"type":"image_url","image_url":{"url":"` + tinyPNG + `"}}`
			body = strings.Replace(imageChat(tinyPNG), first, first+","+first, 1)
		}
		if w := chatSubmit(p, body); bad && w.Code != 502 || !bad && w.Code != 503 {
			t.Fatal(w.Code, w.Body)
		}
		if rows, err := p.history(t.Context()); err != nil || len(rows) != 0 {
			t.Fatal(rows, err)
		}
	}
}

func TestChatPoolSwitchRequiresCompatibleTokenizer(t *testing.T) {
	for _, tc := range []struct {
		name          string
		pools, status int
	}{{"default", 0, 429}, {"compatible", 2, 200}, {"drift", 2, 429}} {
		t.Run(tc.name, func(t *testing.T) {
			p, g, s := chatFixture(t, "vllm", func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/tokenize" {
					return chatTokens(), nil
				}
				if r.URL.Host != "west.test" {
					t.Fatal("wrong actor")
				}
				return chatResponse(resultChat), nil
			})
			c := p.cfg.Clients[subjectURI]
			c.MaxPools = tc.pools
			p.cfg.Clients[subjectURI] = c
			if tc.name == "drift" {
				p.cfg.Backends["west"].Chat.TemplateDigest = model.Hash("different")
			}
			if err := g.Handle(t.Context(), gateway.Event{Pool: "x", Class: c.Class, Plan: s.Plan, RequestID: "other", Action: "START"}); err != nil {
				t.Fatal(err)
			}
			if w := chatSubmit(p, simpleChat); w.Code != tc.status {
				t.Fatal(w.Code, w.Body)
			}
		})
	}
}

func TestTokenizerAllowsNullMetadataButNeverNullTokens(t *testing.T) {
	out := chatResponse(`{"count":2,"tokens":[11,23],"extra":null}`)
	ids, err := readTokens(out, model.Hash("tokenizer"))
	if err != nil || len(ids) != 2 || ids[1] != 23 {
		t.Fatal(ids, err)
	}
}

func TestAmbiguousChatKeys(t *testing.T) {
	p, _, _ := chatFixture(t, "vllm", func(*http.Request) (*http.Response, error) {
		t.Fatal("ambiguous chat payload left router")
		return nil, nil
	})
	body := strings.Replace(simpleChat, `"messages"`, `"meſsages"`, 1)
	if w := chatSubmit(p, body); w.Code != 400 {
		t.Fatal(w.Code)
	}
}

func TestChatRechecksTokenizedTargetBeforeConsideringFallback(t *testing.T) {
	var p *Plane
	var snap Snapshot
	p, _, snap = chatFixture(t, "sglang", func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/tokenize" {
			t.Fatal("sent generation after tokenizer target withdrew")
		}
		snap.Nodes[0].KV = snap.Policy.MaxKV
		if err := p.Apply(t.Context(), snap); err != nil {
			t.Fatal(err)
		}
		return chatTokens(), nil
	})
	c := p.cfg.Clients[subjectURI]
	c.MaxPools = 2
	p.cfg.Clients[subjectURI] = c
	if w := chatSubmit(p, simpleChat); w.Code != 503 {
		t.Fatal(w.Code, w.Body)
	}
	if rows, err := p.history(t.Context()); err != nil || len(rows) > 0 {
		t.Fatal(rows, err)
	}
}

func TestChatPreflightNeedsContextAndVersion(t *testing.T) {
	p, _, s := chatFixture(t, "vllm", func(r *http.Request) (*http.Response, error) {
		return chatResponse(`{"data":[{"id":"chat-prod","model_version":"v2"}]}`), nil
	})
	p.cfg.Backends["east"].Chat.ContextTokens = 80
	if _, err := p.preflight(&s); err == nil {
		t.Error("class exceeds context")
	}
	if p.catalogMatches(t.Context(), p.cfg.Backends["east"], model.Hash("tokenizer")) {
		t.Error("catalog version conflict")
	}
}
