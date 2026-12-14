package model_test

import (
	"infershift/internal/model"
	"infershift/internal/testutil"
	"strings"
	"testing"
)

func TestStrictDecode(t *testing.T) {
	_, e := testutil.Fixture(t)
	text := string(model.Canonical(e))
	for _, invalid := range []string{
		text + "{}",
		strings.Replace(text, ":42,", ":42.0,", 1),
		strings.Replace(text, "\"seed\":42", "\"seed\":1,\"seed\":42", 1),
		strings.Replace(text, "\"seed\":42", "\"seed\":9007199254740992", 1),
		strings.Replace(text, "\"seed\":42", "\"seed\":null", 1),
		strings.Replace(text, "\"seed\":42,", "", 1),
		strings.Replace(text, "\"seed\"", "\"Seed\"", 1),
		strings.Replace(text, "\"seed\"", "\"role\":\"sre\",\"seed\"", 1),
	} {
		var got model.Evaluation
		if err := model.Decode([]byte(invalid), &got); err == nil {
			t.Error(invalid)
		}
	}
}
