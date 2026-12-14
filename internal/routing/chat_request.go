package routing

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"infershift/internal/model"
)

const chatEndpoint = "/v1/chat/completions"

type ChatBackend struct {
	ServedModel, TemplateDigest string
	ContextTokens               int64
	Tools                       bool  `json:",omitempty"`
	ImageTokens                 int64 `json:",omitempty"`
}

var validToolName = regexp.MustCompile(`^[a-zA-Z_0-9-]{1,64}$`).MatchString

func (b Backend) validChat() bool {
	if b.Chat == nil {
		return true
	}
	v := b.Chat
	return (b.Engine == "vllm" || b.Engine == "sglang" || b.Engine == "custom") && b.Stage == "unified" &&
		(v.ServedModel == b.Model || slices.Contains(b.Aliases, v.ServedModel)) &&
		model.Digest.MatchString(v.TemplateDigest) && v.ContextTokens >= 2 && v.ContextTokens <= 2e6 && v.ImageTokens >= 0 && v.ImageTokens < v.ContextTokens
}

func (c Client) validChat() bool {
	if !c.Chat {
		return len(c.Tools) == 0 && c.MaxImages == 0
	}
	if !model.Digest.MatchString(c.TokenizerDigest) || c.Mode != "unified" || c.MaxImages < 0 || c.MaxImages > 4 || len(c.Tools) > 32 {
		return false
	}
	for i, v := range c.Tools {
		if !validToolName(v) || slices.Contains(c.Tools[:i], v) {
			return false
		}
	}
	return true
}

func (c Client) compatible(b Backend, q Query) bool {
	return !c.Chat || b.Chat != nil && q.Input <= b.Chat.ContextTokens-q.Output && (len(c.Tools) == 0 || b.Chat.Tools) && (c.MaxImages == 0 || b.Chat.ImageTokens > 0)
}

// Chat permits null content and decimal sampling parameters, which are
// intentionally forbidden by the signed control protocol.
func wireJSON(raw []byte, request bool) bool {
	if !utf8.Valid(raw) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var read func(int, bool) bool
	read = func(depth int, schema bool) bool {
		if depth > 32 {
			return false
		}
		tok, err := d.Token()
		if err != nil {
			return false
		}
		switch tok {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				key, err := d.Token()
				k, ok := key.(string)
				if !ok || err != nil || len(k) > 256 || len(seen) >= 1024 {
					return false
				}
				if !schema {
					lower := strings.ToLower(k)
					if request && (k != lower || strings.IndexFunc(k, func(r rune) bool { return r > 127 }) >= 0) {
						return false
					}
					k = lower
				}
				if seen[k] || !read(depth+1, schema || k == "parameters") {
					return false
				}
				seen[k] = true
			}
		case json.Delim('['):
			for d.More() {
				if !read(depth+1, schema) {
					return false
				}
			}
		default:
			return true
		}
		_, err = d.Token()
		return err == nil
	}
	if !read(0, false) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

func strictFields(raw []byte, v any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(v) == nil
}

type chatRequest struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	MaxTokens     *int64        `json:"max_tokens,omitempty"`
	MaxCompletion *int64        `json:"max_completion_tokens,omitempty"`
	Stream        bool          `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options,omitempty"`
	Temperature *float64        `json:"temperature,omitempty"`
	TopP        *float64        `json:"top_p,omitempty"`
	N           *int64          `json:"n,omitempty"`
	Tools       []tool          `json:"tools,omitempty"`
	ToolChoice  json.RawMessage `json:"tool_choice,omitempty"`
	Parallel    *bool           `json:"parallel_tool_calls,omitempty"`
}

type tool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Parameters  json.RawMessage `json:"parameters,omitempty"`
		Strict      *bool           `json:"strict,omitempty"`
	} `json:"function"`
}
type chatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content,omitempty"`
	Calls   []toolCall      `json:"tool_calls,omitempty"`
	ID      string          `json:"tool_call_id,omitempty"`
}
type toolCall struct {
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Index    *int   `json:"index,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments,omitempty"`
	} `json:"function"`
}
type contentPart struct {
	Type  string `json:"type"`
	Text  string `json:"text,omitempty"`
	Image *struct {
		URL    string `json:"url"`
		Detail string `json:"detail,omitempty"`
	} `json:"image_url,omitempty"`
}

func inlineImage(url string) bool {
	prefix, data, ok := strings.Cut(url, ",")
	if !ok || (prefix != "data:image/png;base64" && prefix != "data:image/jpeg;base64") || strings.ContainsAny(data, "\r\n") {
		return false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(data)
	if err != nil || len(raw) > 512<<10 {
		return false
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(raw))
	return err == nil && prefix == "data:image/"+format+";base64" && cfg.Width > 0 && cfg.Height > 0 && cfg.Width <= 4096 && cfg.Height <= 4096 && cfg.Width*cfg.Height <= 4<<20
}

func (m chatMessage) content() (int, bool) {
	var text string
	if json.Unmarshal(m.Content, &text) == nil && text != "" {
		return 0, true
	}
	var parts []contentPart
	if m.Role != "user" || !strictFields(m.Content, &parts) || len(parts) == 0 || len(parts) > 32 {
		return 0, false
	}
	n := 0
	for _, part := range parts {
		switch part.Type {
		case "text":
			if part.Text == "" || part.Image != nil {
				return 0, false
			}
		case "image_url":
			if part.Text != "" || part.Image == nil || !slices.Contains([]string{"", "auto", "low", "high"}, part.Image.Detail) || !inlineImage(part.Image.URL) {
				return 0, false
			}
			n++
		default:
			return 0, false
		}
	}
	return n, true
}

func (call toolCall) valid(names []string) bool {
	args := []byte(call.Function.Arguments)
	return validSession(call.ID) && call.Type == "function" && slices.Contains(names, call.Function.Name) && len(args) > 0 && len(args) <= 65536 && wireJSON(args, false) && bytes.TrimSpace(args)[0] == '{'
}

func (req chatRequest) validateMessages(c Client) (int, bool) {
	if len(req.Messages) < 1 || len(req.Messages) > 128 {
		return 0, false
	}
	pending, seen := map[string]bool{}, map[string]bool{}
	images := 0
	for _, m := range req.Messages {
		if (m.Role == "tool") != (m.ID != "") || len(pending) > 0 && m.Role != "tool" {
			return 0, false
		}
		switch m.Role {
		case "user", "system", "developer", "assistant":
		case "tool":
			if !pending[m.ID] {
				return 0, false
			}
			delete(pending, m.ID)
		default:
			return 0, false
		}
		if len(m.Calls) > 0 {
			if m.Role != "assistant" || len(m.Calls) > 16 {
				return 0, false
			}
			for _, call := range m.Calls {
				if call.Index != nil || seen[call.ID] || !call.valid(c.Tools) {
					return 0, false
				}
				seen[call.ID], pending[call.ID] = true, true
			}
			if len(m.Content) == 0 || string(m.Content) == "null" || string(m.Content) == `""` {
				continue
			}
		}
		n, ok := m.content()
		images += n
		if !ok || images > c.MaxImages {
			return 0, false
		}
	}
	return images, len(pending) == 0
}

type toolPolicy struct {
	names            []string
	required, single bool
}

func (req chatRequest) toolPolicy(c Client) (toolPolicy, bool) {
	var p toolPolicy
	if len(req.Tools) == 0 {
		return p, len(req.ToolChoice) == 0 && req.Parallel == nil
	}
	p.single = req.Parallel != nil && !*req.Parallel
	for _, t := range req.Tools {
		name := t.Function.Name
		if t.Type != "function" || !slices.Contains(c.Tools, name) || slices.Contains(p.names, name) {
			return p, false
		}
		if t.Function.Parameters != nil {
			var schema struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(t.Function.Parameters, &schema) != nil || schema.Type != "object" {
				return p, false
			}
		}
		p.names = append(p.names, name)
	}
	if len(req.ToolChoice) == 0 {
		return p, true
	}
	var choice string
	if json.Unmarshal(req.ToolChoice, &choice) == nil {
		switch choice {
		case "none":
			p.names = nil
		case "auto":
		case "required":
			p.required = true
		default:
			return p, false
		}
	} else {
		var selected struct {
			Type     string `json:"type"`
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		}
		if !strictFields(req.ToolChoice, &selected) || selected.Type != "function" || !slices.Contains(p.names, selected.Function.Name) {
			return p, false
		}
		p.names = []string{selected.Function.Name}
		p.required = true
	}
	return p, true
}

func parseChat(raw []byte, c Client) (chatRequest, toolPolicy, int, error) {
	var req chatRequest
	bad := model.Fail(400, "invalid-chat")
	if !wireJSON(raw, true) || !strictFields(raw, &req) || req.Model != c.Model || (req.MaxTokens == nil) == (req.MaxCompletion == nil) ||
		req.StreamOptions != nil && !req.Stream || req.N != nil && *req.N != 1 || req.Temperature != nil && (*req.Temperature < 0 || *req.Temperature > 2) ||
		req.TopP != nil && (*req.TopP <= 0 || *req.TopP > 1) {
		return req, toolPolicy{}, 0, bad
	}
	if req.MaxCompletion != nil {
		req.MaxTokens, req.MaxCompletion = req.MaxCompletion, nil
	}
	if *req.MaxTokens < 1 || *req.MaxTokens > 1e6 {
		return req, toolPolicy{}, 0, bad
	}
	policy, ok := req.toolPolicy(c)
	if !ok {
		return req, policy, 0, bad
	}
	images, ok := req.validateMessages(c)
	if !ok {
		return req, policy, 0, bad
	}
	return req, policy, images, nil
}
