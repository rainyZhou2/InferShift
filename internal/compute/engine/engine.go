package engine

import (
	"math"
	"strconv"
	"strings"
)

type Profile struct {
	Name, Title, Waiting, Running string
	Entrypoint                    string
}

func Profiles() []Profile {
	return []Profile{
		{"vllm", "vLLM", "vllm:num_requests_waiting", "vllm:num_requests_running", "vllm"},
		{"sglang", "SGLang", "sglang:num_queue_reqs", "sglang:num_running_reqs", "python3"},
		{"trt-llm", "TensorRT-LLM", "infershift_requests_waiting", "infershift_requests_running", ""},
		{"dynamo", "Dynamo", "infershift_requests_waiting", "infershift_requests_running", ""},
		{"llm-d", "llm-d", "infershift_requests_waiting", "infershift_requests_running", ""},
		{"custom", "Custom", "infershift_requests_waiting", "infershift_requests_running", ""},
	}
}

func Lookup(name string) (Profile, bool) {
	for _, p := range Profiles() {
		if p.Name == name {
			return p, true
		}
	}
	return Profile{}, false
}

type Process struct {
	Command, Args []string
	Env           map[string]string
}

func (p Profile) Launch(model, stage string, parallel int64) Process {
	tp := strconv.FormatInt(parallel, 10)
	l := Process{Env: map[string]string{"INFERSHIFT_MODEL": model, "INFERSHIFT_STAGE": stage, "INFERSHIFT_PARALLEL": tp, "INFERSHIFT_PORT": "8000"}}
	if p.Entrypoint != "" {
		l.Command = []string{p.Entrypoint}
		switch p.Name {
		case "vllm":
			l.Args = []string{"serve", "/models", "--tensor-parallel-size", tp}
		case "sglang":
			l.Args = []string{"-m", "sglang.launch_server", "--model-path", "/models", "--tp-size", tp}
		}
		l.Args = append(l.Args, "--served-model-name", model, "--host", "0.0.0.0", "--port", "8000")
	}
	return l
}

func (p Profile) Load(raw string) (int64, int64, bool) {
	var counts [2]int64
	var seen [2]bool
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		for idx, key := range []string{p.Waiting, p.Running} {
			if !strings.HasPrefix(line, key) || len(line) <= len(key) || !strings.ContainsRune("{ \t", rune(line[len(key)])) {
				continue
			}
			tail := line[len(key):]
			if tail[0] == '{' {
				end := strings.LastIndexByte(tail, '}')
				if end < 0 {
					return 0, 0, false
				}
				tail = tail[end+1:]
			}
			fields := strings.Fields(tail)
			if len(fields) == 0 {
				return 0, 0, false
			}
			n, err := strconv.ParseFloat(fields[0], 64)
			if err != nil || n < 0 || n > 1e9 || math.Trunc(n) != n {
				return 0, 0, false
			}
			counts[idx] += int64(n)
			seen[idx] = true
		}
	}
	return counts[0], counts[1], seen[0] && seen[1]
}
