package routing

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestModelEachFrame(t *testing.T) {
	b := Backend{Model: "chat", Version: "v1", Aliases: []string{"chat-a"}}
	good := `{"model":"chat-a","choices":[{"text":"first"}]}`
	for _, bad := range []string{`"model":"other"`, `"model":null`, `"model":"chat","model_version":"v2"`, `"model":"other","model":"chat"`} {
		last := "{" + bad + `,"choices":[{"text":"drift","finish_reason":"stop"}]}`
		for _, prefix := range []string{"", "data: " + good + "\n\n"} {
			w := httptest.NewRecorder()
			wrote, err := stream(w, strings.NewReader(prefix+"data: "+last+"\n\ndata: [DONE]\n\n"), b)
			if err == nil || wrote != (prefix != "") || strings.Contains(w.Body.String(), "drift") {
				t.Fatal(err, w.Body.String())
			}
		}
	}
}
