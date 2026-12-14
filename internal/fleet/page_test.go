package fleet

import (
	"fmt"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func TestBoundedPages(t *testing.T) {
	s := Service{DB: &testutil.Memory{}, Now: time.Now}
	for i := range 300 {
		cmd := register()
		key := fmt.Sprintf("s%04d", i)
		cmd.Config.Pool = key
		cmd.Config.ID = key
		cmd.RequestID = key
		if _, err := s.Command(t.Context(), admin, cmd); err != nil {
			t.Fatal(err)
		}
	}
	cursor := ""
	count := 0
	for {
		rows, next, err := s.Page(t.Context(), admin.Domain, cursor, 32)
		if err != nil || len(rows) > 32 {
			t.Fatal(err)
		}
		for _, c := range rows {
			if c.ID != fmt.Sprintf("s%04d", count) {
				t.Fatal(c.ID)
			}
			count++
		}
		cursor = next
		if cursor == "" {
			break
		}
	}
	if count != 300 {
		t.Fatal(count)
	}
}
