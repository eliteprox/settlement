package lifecycle

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/pymthouse/settlement/internal/config"
	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/openmeter"
)

func TestPaidInvoiceRefillsOnlyItsGrantAndReplaysAfterLostResponse(t *testing.T) {
	om, sc := newFakeOpenMeter(t), newFakeStripe(t)
	inv := draftInvoice()
	inv.Metadata = openmeter.Metadata{"m4_grant_id": "grant_a", "stripe_livemode": "false"}
	om.putInvoice(inv)
	om.putCustomerMetadata(inv.Customer.ID, openmeter.Metadata{})
	s := newTestSettler(t, om, sc, func(c *config.Stripe) { c.SandboxSecretKey = "sk_test_bridge" })
	ctx := context.Background()
	if _, err := s.DriveInvoice(ctx, &inv); err != nil {
		t.Fatal(err)
	}
	si := sc.OnlyInvoice(t)
	sc.SetInvoiceStatus(si.ID, "paid")
	inv.Status = openmeter.StatusPaid
	inv.StatusDetails.ExtendedStatus = "paid"
	inv.ExternalIDs.Invoicing = si.ID
	om.putInvoice(inv)
	var tokenBytes [32]byte
	if _, err := rand.Read(tokenBytes[:]); err != nil {
		t.Fatal(err)
	}
	token := hex.EncodeToString(tokenBytes[:])
	var mu sync.Mutex
	applied := map[string]string{}
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/clearinghouse/tenants/grant_a/grant/top-up" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Errorf("unexpected grant request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var body struct {
			Ref    string                            `json:"operation_ref"`
			Amount struct{ Amount, Currency string } `json:"amount"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Ref != "invoice-grant:v1:sbx:om:"+inv.ID || body.Amount.Currency != "USD" || body.Amount.Amount != "42.50" {
			t.Errorf("unexpected M4 funding command %+v", body)
		}
		mu.Lock()
		defer mu.Unlock()
		if prior, ok := applied[body.Ref]; ok && prior != body.Amount.Amount {
			t.Errorf("changed replay %v", body)
		}
		applied[body.Ref] = body.Amount.Amount
		attempts++
		if attempts == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		} // store committed, response lost
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	bridge := &config.PaymentBridge{PrivateURL: server.URL, Token: token, CustomerGrants: map[string]string{"sandbox:" + inv.Customer.ID: "grant_a"}}
	s.SetPaymentBridge(bridge)
	if _, err := s.HandleOpenMeterNotification(ctx, notificationFor(t, inv.ID, "invoice.updated")); err == nil || faults.IsPermanent(err) {
		t.Fatalf("lost answer must be retried: %v", err)
	}
	paidEvent := func(id, account string) []byte {
		return []byte(fmt.Sprintf(`{"type":"invoice.paid","account":%q,"livemode":false,"data":{"object":{"id":%q,"metadata":{"openmeter_invoice_id":%q}}}}`, account, id, inv.ID))
	}
	if _, err := s.HandleStripeEvent(ctx, paidEvent(si.ID, "")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HandleOpenMeterNotification(ctx, notificationFor(t, inv.ID, "invoice.updated")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HandleStripeEvent(ctx, paidEvent("in_other", "")); !faults.IsPermanent(err) {
		t.Fatalf("unlinked payment: %v", err)
	}
	if _, err := s.HandleStripeEvent(ctx, paidEvent(si.ID, "acct_other")); !faults.IsPermanent(err) {
		t.Fatalf("wrong account: %v", err)
	}
	for _, grant := range []string{"", "grant_other"} {
		inv.Metadata["m4_grant_id"] = grant
		if _, err := s.DriveInvoice(ctx, &inv); !faults.IsPermanent(err) {
			t.Fatalf("untrusted grant %q: %v", grant, err)
		}
	}
	inv.Metadata["m4_grant_id"] = "grant_a"
	sc.SetInvoiceStatus(si.ID, "open")
	if _, err := s.DriveInvoice(ctx, &inv); !faults.IsPermanent(err) {
		t.Fatalf("unpaid Stripe invoice: %v", err)
	}
	s.SetPaymentBridge(nil)
	if handler, err := s.DriveInvoice(ctx, &inv); err != nil || handler != HandlerNoop {
		t.Fatalf("disabled bridge: %q, %v", handler, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 3 || len(applied) != 1 {
		t.Fatalf("funding: %d attempts, %v applied", attempts, applied)
	}
}
