package m4

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pymthouse/settlement/internal/faults"
)

func TestTopUpGrantSendsTheAdminCommand(t *testing.T) {
	var got struct {
		Ref    string                            `json:"operation_ref"`
		Amount struct{ Amount, Currency string } `json:"amount"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/clearinghouse/tenants/grant_a/grant/top-up" ||
			r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	if err := New(server.URL, "tok").TopUpGrant(context.Background(), "grant_a", "invoice-grant:v1:sbx:om:inv_1", 4250); err != nil {
		t.Fatal(err)
	}
	if got.Ref != "invoice-grant:v1:sbx:om:inv_1" || got.Amount.Amount != "42.50" || got.Amount.Currency != "USD" {
		t.Fatalf("unexpected body %+v", got)
	}
}

func TestTopUpGrantClassifiesFailures(t *testing.T) {
	cases := map[int]bool{ // status -> permanent
		http.StatusServiceUnavailable: false,
		http.StatusTooManyRequests:    false,
		http.StatusRequestTimeout:     false,
		http.StatusConflict:           true,
		http.StatusNotFound:           true,
		http.StatusUnauthorized:       true,
	}
	for status, permanent := range cases {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		err := New(server.URL, "tok").TopUpGrant(context.Background(), "grant_a", "ref", 1)
		server.Close()
		if err == nil || faults.IsPermanent(err) != permanent {
			t.Errorf("HTTP %d: err=%v, want permanent=%t", status, err, permanent)
		}
	}
}

func TestTopUpGrantRejectsUnsafeGrantIDs(t *testing.T) {
	for _, grant := range []string{"", ".", "..", "a/b", "a?b", "a%2f", "a\nb"} {
		if err := New("http://unused.invalid", "tok").TopUpGrant(context.Background(), grant, "ref", 1); !faults.IsPermanent(err) {
			t.Errorf("grant %q: %v", grant, err)
		}
	}
}
