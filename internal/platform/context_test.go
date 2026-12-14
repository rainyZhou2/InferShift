package platform_test

import (
	"infershift/internal/control"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"net/http/httptest"
	"testing"
)

func TestIdentityAndQuotaIsolation(t *testing.T) {
	a := control.Identity{Tenant: "one", Scope: "site", Subject: "operator", Role: "operator"}
	r := platform.With(httptest.NewRequest("GET", "/", nil), a, false)
	if platform.Identity(r) != a || platform.Lab(r) || platform.Domain(a) != "one/site/" {
		t.Fatal("invalid identity")
	}
	err := store.Update(t.Context(), &testutil.Memory{}, func(tx *store.Tx) error {
		tx.Put("quota/other/site/", platform.Quota{RPS: 100})
		q, err := platform.Limits(tx, platform.Domain(a))
		if q.RPS != 0 {
			t.Fatal(q)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
