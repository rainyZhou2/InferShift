package edge

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"

	"infershift/internal/model"
)

const responseLimit = 16 << 20

// The regional router checks individual model and tool frames. Edge verifies
// transport completeness separately and withholds DONE until its receipt commits.
func relay(w http.ResponseWriter, resp *http.Response) ([]byte, bool, error) {
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || len(resp.Header.Values("Content-Type")) != 1 || resp.ContentLength > responseLimit {
		return nil, false, model.ErrJSON
	}
	reader := &io.LimitedReader{R: resp.Body, N: responseLimit + 1}
	if media == "application/json" {
		raw, err := io.ReadAll(reader)
		if err != nil || reader.N == 0 || !json.Valid(raw) || bytes.TrimSpace(raw)[0] != '{' {
			return nil, false, model.ErrJSON
		}
		return raw, false, nil
	}
	if media != "text/event-stream" || resp.StatusCode != 200 {
		return nil, false, model.ErrJSON
	}
	scan := bufio.NewScanner(reader)
	scan.Buffer(make([]byte, 4096), 1<<20)
	started, finished, done, used := false, false, false, false
	var pending bytes.Buffer
	for scan.Scan() {
		line := scan.Text()
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if done || !strings.HasPrefix(line, "data:") {
			return nil, started, model.ErrJSON
		}
		data := strings.TrimSpace(line[len("data:"):])
		if data == "[DONE]" && finished {
			done = true
			continue
		}
		var frame struct {
			Choices []struct {
				Reason string `json:"finish_reason"`
				Delta  struct {
					Calls json.RawMessage `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *json.RawMessage `json:"usage"`
		}
		if json.Unmarshal([]byte(data), &frame) != nil || frame.Choices == nil {
			return nil, started, model.ErrJSON
		}
		if finished {
			if used || len(frame.Choices) != 0 || frame.Usage == nil {
				return nil, started, model.ErrJSON
			}
			used = true
		} else {
			if len(frame.Choices) != 1 {
				return nil, started, model.ErrJSON
			}
			switch frame.Choices[0].Reason {
			case "stop", "length", "tool_calls":
				finished = true
			case "":
			default:
				return nil, started, model.ErrJSON
			}
		}
		if finished || pending.Len() > 0 || len(frame.Choices[0].Delta.Calls) > 0 {
			if pending.Len()+len(line)+2 > 2<<20 {
				return nil, started, model.ErrJSON
			}
			pending.WriteString(line)
			pending.WriteString("\n\n")
			continue
		}
		if !started {
			w.Header().Set("Content-Type", media)
			started = true
		}
		if _, err := io.WriteString(w, line+"\n\n"); err != nil {
			return nil, started, err
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			return nil, started, err
		}
	}
	if scan.Err() != nil || reader.N == 0 || !done {
		return nil, started, model.ErrJSON
	}
	if !started {
		w.Header().Set("Content-Type", media)
	}
	pending.WriteString("data: [DONE]\n\n")
	return pending.Bytes(), started, nil
}
