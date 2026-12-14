package engine

import "testing"

func TestEngineContracts(t *testing.T) {
	for _, name := range []string{"vllm", "sglang", "trt-llm", "dynamo", "llm-d", "custom"} {
		p, ok := Lookup(name)
		if !ok || p.Name != name {
			t.Fatal(name)
		}
		l := p.Launch("chat", "unified", 2)
		if len(l.Env) == 0 {
			t.Fatal(name)
		}
		if name == "vllm" && len(l.Args) == 0 {
			t.Fatal(l)
		}
		q, active, ok := p.Load(p.Waiting + " 3\n" + p.Running + " 2\n")
		if !ok || q != 3 || active != 2 {
			t.Fatal(name, q, active)
		}
		for _, raw := range []string{"", p.Waiting + " NaN\n" + p.Running + " 2", p.Waiting + " 1\n"} {
			if _, _, ok = p.Load(raw); ok {
				t.Fatal(raw)
			}
		}
	}
	if _, ok := Lookup("missing"); ok {
		t.Fatal("unknown engine")
	}
}
