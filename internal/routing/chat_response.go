package routing

import (
	"bytes"
	"encoding/json"
)

type chatAnswer struct {
	Role      string          `json:"role"`
	Content   *string         `json:"content"`
	Reasoning *string         `json:"reasoning_content"`
	Calls     []toolCall      `json:"tool_calls"`
	Legacy    json.RawMessage `json:"function_call"`
}
type chatChoice struct {
	Index   *int        `json:"index"`
	Reason  string      `json:"finish_reason"`
	Message *chatAnswer `json:"message"`
	Delta   *chatAnswer `json:"delta"`
}
type chatFrame struct {
	Model   string          `json:"model"`
	ID      string          `json:"id"`
	Choices []chatChoice    `json:"choices"`
	Error   json.RawMessage `json:"error"`
	Usage   *struct {
		Input  *int64 `json:"prompt_tokens"`
		Output *int64 `json:"completion_tokens"`
		Total  *int64 `json:"total_tokens"`
	} `json:"usage"`
}

func (f *chatFrame) parse(raw []byte, b Backend, input, output int64) bool {
	if !wireJSON(raw, false) || !b.matchesResponse(raw) || json.Unmarshal(raw, f) != nil || f.Model != b.Chat.ServedModel ||
		len(f.Error) > 0 || f.Choices == nil || len(f.Choices) > 1 {
		return false
	}
	if len(f.Choices) == 1 && (f.Choices[0].Index == nil || *f.Choices[0].Index != 0) {
		return false
	}
	if u := f.Usage; u != nil {
		if u.Input == nil || u.Output == nil || u.Total == nil || *u.Input < 1 || *u.Input > input || *u.Output < 0 || *u.Output > output || *u.Total != *u.Input+*u.Output {
			return false
		}
	}
	return true
}
func (a chatAnswer) legacy() bool { return len(a.Legacy) > 0 && string(a.Legacy) != "null" }

func (p toolPolicy) complete(reason string, calls []toolCall, content bool) bool {
	switch reason {
	case "stop", "length":
		return len(calls) == 0 && !p.required && content
	case "tool_calls":
		if len(calls) == 0 || len(calls) > 16 || p.single && len(calls) != 1 {
			return false
		}
		seen := map[string]bool{}
		for i, call := range calls {
			if call.Index != nil && *call.Index != i || seen[call.ID] || !call.valid(p.names) {
				return false
			}
			seen[call.ID] = true
		}
		return true
	}
	return false
}

func (v *chatDispatch) terminal(raw []byte, b Backend, output int64) bool {
	var f chatFrame
	if !f.parse(raw, b, v.input, output) || len(f.Choices) != 1 {
		return false
	}
	c := f.Choices[0]
	a := c.Message
	return a != nil && c.Delta == nil && a.Role == "assistant" && !a.legacy() && v.policy.complete(c.Reason, a.Calls, a.Content != nil || a.Reasoning != nil)
}

type chatStreamState struct {
	dispatch                    *chatDispatch
	backend                     Backend
	limit                       int64
	id                          string
	received, content, terminal bool
	fragments                   []toolCall
	args                        [16]bytes.Buffer
}

func (s *chatStreamState) appendCalls(calls []toolCall) bool {
	for _, part := range calls {
		if part.Index == nil || *part.Index < 0 || *part.Index > len(s.fragments) || *part.Index >= len(s.args) || len(s.dispatch.policy.names) == 0 {
			return false
		}
		i := *part.Index
		if i == len(s.fragments) {
			if !validSession(part.ID) || part.Type != "function" {
				return false
			}
			s.fragments = append(s.fragments, toolCall{ID: part.ID, Type: part.Type})
		} else if part.ID != "" || part.Type != "" && part.Type != "function" {
			return false
		}
		f := &s.fragments[i].Function
		if len(f.Name)+len(part.Function.Name) > 64 || s.args[i].Len()+len(part.Function.Arguments) > 65536 {
			return false
		}
		f.Name += part.Function.Name
		s.args[i].WriteString(part.Function.Arguments)
	}
	return true
}

func (s *chatStreamState) accept(raw []byte) (valid, complete, hold bool) {
	var f chatFrame
	if !f.parse(raw, s.backend, s.dispatch.input, s.limit) || s.received && f.ID != s.id {
		return
	}
	s.received, s.id = true, f.ID
	if s.terminal {
		if len(f.Choices) == 0 && s.dispatch.usage && f.Usage != nil {
			return true, true, true
		}
		return
	}
	if len(f.Choices) != 1 {
		return
	}
	c := f.Choices[0]
	a := c.Delta
	if a == nil || c.Message != nil || a.Role != "" && a.Role != "assistant" || a.legacy() || !s.appendCalls(a.Calls) {
		return
	}
	s.content = s.content || a.Content != nil && *a.Content != "" || a.Reasoning != nil && *a.Reasoning != ""
	if c.Reason == "" {
		if a.Role == "" && a.Content == nil && a.Reasoning == nil && len(a.Calls) == 0 {
			return
		}
		return true, false, len(s.fragments) > 0
	}
	for i := range s.fragments {
		s.fragments[i].Function.Arguments = s.args[i].String()
	}
	if !s.dispatch.policy.complete(c.Reason, s.fragments, s.content) {
		return
	}
	s.terminal = true
	return true, !s.dispatch.usage, true
}
