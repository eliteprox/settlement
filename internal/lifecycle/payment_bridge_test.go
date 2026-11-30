package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/pymthouse/settlement/internal/config"
	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/metrics"
	"github.com/pymthouse/settlement/internal/openmeter"
	"github.com/pymthouse/settlement/internal/stripe"
)

const bridgeToken = "m4-admin-test-token"

// fakeM4 models the clearinghouse operation ledger: the first command for a
// ref is recorded forever and every repeat is answered from it.
type fakeM4 struct {
	t *testing.T

	mu sync.Mutex
	// posts counts every top-up request, including replays.
	posts int
	// ledger maps operation_ref to the grant and amount first applied.
	ledger map[string]string
	// loseNext records the command but answers 503, a lost response.
	loseNext int
}

func newFakeM4(t *testing.T) (*fakeM4, *httptest.Server) {
	t.Helper()
	f := &fakeM4{t: t, ledger: map[string]string{}}
	server := httptest.NewServer(http.HandlerFunc(f.topUp))
	t.Cleanup(server.Close)
	return f, server
}

func (f *fakeM4) topUp(w http.ResponseWriter, r *http.Request) {
	grant, ok := strings.CutPrefix(r.URL.Path, "/v1/clearinghouse/tenants/")
	grant, ok2 := strings.CutSuffix(grant, "/grant/top-up")
	if r.Method != http.MethodPost || !ok || !ok2 || r.Header.Get("Authorization") != "Bearer "+bridgeToken {
		f.t.Errorf("unexpected M4 request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var body struct {
		Ref    string                            `json:"operation_ref"`
		Amount struct{ Amount, Currency string } `json:"amount"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Amount.Currency != "USD" {
		f.t.Errorf("bad M4 body %+v: %v", body, err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.posts++
	command := grant + " " + body.Amount.Amount
	if prior, seen := f.ledger[body.Ref]; seen && prior != command {
		w.WriteHeader(http.StatusConflict)
		return
	}
	f.ledger[body.Ref] = command
	if f.loseNext > 0 {
		f.loseNext--
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeM4) snapshot() (int, map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ledger := make(map[string]string, len(f.ledger))
	for k, v := range f.ledger {
		ledger[k] = v
	}
	return f.posts, ledger
}

// bridgeFixture is a sandbox usage invoice drafted with the bridge on.
type bridgeFixture struct {
	om  *fakeOpenMeter
	sc  *fakeStripe
	m4  *fakeM4
	s   *Settler
	inv openmeter.Invoice
	si  *stripe.Invoice
	now time.Time
}

func newBridgeFixture(t *testing.T, customer openmeter.Metadata) *bridgeFixture {
	t.Helper()
	f := &bridgeFixture{om: newFakeOpenMeter(t), sc: newFakeStripe(t), now: time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)}
	var server *httptest.Server
	f.m4, server = newFakeM4(t)
	f.inv = draftInvoice()
	f.inv.Metadata = openmeter.Metadata{"stripe_livemode": "false"}
	f.om.putInvoice(f.inv)
	f.om.putCustomerMetadata(f.inv.Customer.ID, customer)
	f.s = newTestSettler(t, f.om, f.sc, func(c *config.Stripe) { c.SandboxSecretKey = "sk_test_bridge" })
	f.s.SetPaymentBridge(&config.PaymentBridge{PrivateURL: server.URL, Token: bridgeToken})
	if _, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil {
		t.Fatal(err)
	}
	f.si = f.sc.OnlyInvoice(t)
	return f
}

// markPaid moves both sides to paid, as Stripe collection followed by the
// payment/status trigger would.
func (f *bridgeFixture) markPaid() {
	f.sc.SetInvoiceStatus(f.si.ID, "paid")
	f.inv.Status = openmeter.StatusPaid
	f.inv.StatusDetails.ExtendedStatus = "paid"
	f.inv.ExternalIDs.Invoicing = f.si.ID
	f.om.putInvoice(f.inv)
}

// rebind changes the customer's current binding and expires the metadata cache.
func (f *bridgeFixture) rebind(customer openmeter.Metadata) {
	f.om.putCustomerMetadata(f.inv.Customer.ID, customer)
	f.now = f.now.Add(2 * time.Minute)
	now := f.now
	f.s.SetClock(func() time.Time { return now })
}

func (f *bridgeFixture) paidEvent(stripeInvoiceID, account string) []byte {
	return []byte(fmt.Sprintf(`{"id":"evt_paid","type":"invoice.paid","account":%q,"livemode":false,"data":{"object":{"id":%q,"metadata":{"openmeter_invoice_id":%q}}}}`,
		account, stripeInvoiceID, f.inv.ID))
}

func bound() openmeter.Metadata {
	return openmeter.Metadata{MetaM4GrantID: "grant_a", "stripe_livemode": "false"}
}

func unbound() openmeter.Metadata { return openmeter.Metadata{"stripe_livemode": "false"} }

func refillCount(outcome string) float64 {
	var m dto.Metric
	if err := metrics.M4GrantRefills.WithLabelValues(outcome).Write(&m); err != nil {
		panic(err)
	}
	return m.GetCounter().GetValue()
}

func TestDraftSyncFreezesTheCustomerGrantOnTheStripeInvoice(t *testing.T) {
	f := newBridgeFixture(t, bound())
	if got := f.sc.OnlyInvoice(t).Metadata[MetaM4GrantID]; got != "grant_a" {
		t.Fatalf("draft froze m4_grant_id=%q, want grant_a", got)
	}

	// Write-once: a redelivered draft after a rebind keeps the frozen value.
	f.rebind(openmeter.Metadata{MetaM4GrantID: "grant_b", "stripe_livemode": "false"})
	f.inv.ExternalIDs.Invoicing = f.si.ID
	if _, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil {
		t.Fatal(err)
	}
	if got := f.sc.OnlyInvoice(t).Metadata[MetaM4GrantID]; got != "grant_a" {
		t.Fatalf("redelivery overwrote frozen grant with %q", got)
	}
}

func TestIssuingSyncFreezesAnInvoiceDraftedBeforeTheBridge(t *testing.T) {
	om, sc := newFakeOpenMeter(t), newFakeStripe(t)
	_, server := newFakeM4(t)
	inv := draftInvoice()
	inv.Metadata = openmeter.Metadata{"stripe_livemode": "false"}
	om.putInvoice(inv)
	om.putCustomerMetadata(inv.Customer.ID, bound())
	s := newTestSettler(t, om, sc, func(c *config.Stripe) { c.SandboxSecretKey = "sk_test_bridge" })
	ctx := context.Background()
	if _, err := s.DriveInvoice(ctx, &inv); err != nil {
		t.Fatal(err)
	}
	si := sc.OnlyInvoice(t)
	if si.Metadata[MetaM4GrantID] != "" {
		t.Fatal("bridge off must not stamp a grant")
	}

	s.SetPaymentBridge(&config.PaymentBridge{PrivateURL: server.URL, Token: bridgeToken})
	inv.StatusDetails.ExtendedStatus = "issuing.sync"
	inv.ExternalIDs.Invoicing = si.ID
	om.putInvoice(inv)
	if _, err := s.DriveInvoice(ctx, &inv); err != nil {
		t.Fatal(err)
	}
	if got := sc.OnlyInvoice(t); got.Metadata[MetaM4GrantID] != "grant_a" || got.Status == "draft" {
		t.Fatalf("issuing left status=%s m4_grant_id=%q", got.Status, got.Metadata[MetaM4GrantID])
	}
}

func TestPaidInvoiceRefillsItsFrozenGrantOnceAcrossReplays(t *testing.T) {
	f := newBridgeFixture(t, bound())
	f.markPaid()
	f.m4.loseNext = 1
	ctx := context.Background()
	before := refillCount(refillRefilled)

	// The first answer is lost after M4 committed: retryable, not permanent.
	if _, err := f.s.HandleOpenMeterNotification(ctx, notificationFor(t, f.inv.ID, "invoice.updated")); err == nil || faults.IsPermanent(err) {
		t.Fatalf("lost answer must be retried: %v", err)
	}
	// Stripe's paid webhook, the OpenMeter notification and a reconcile
	// re-drive all replay the identical command.
	if _, err := f.s.HandleStripeEvent(ctx, f.paidEvent(f.si.ID, "")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.HandleOpenMeterNotification(ctx, notificationFor(t, f.inv.ID, "invoice.updated")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.DriveInvoice(ctx, &f.inv); err != nil {
		t.Fatal(err)
	}

	posts, ledger := f.m4.snapshot()
	want := map[string]string{"invoice-grant:v1:sbx:om:" + f.inv.ID: "grant_a 42.50"}
	if posts != 4 || fmt.Sprint(ledger) != fmt.Sprint(want) {
		t.Fatalf("M4 saw %d posts, ledger %v; want 4 posts, ledger %v", posts, ledger, want)
	}
	if got := refillCount(refillRefilled) - before; got != 3 {
		t.Fatalf("refilled metric moved by %v, want 3 acknowledged replays", got)
	}
}

func TestPaidEventFromTheWrongSourceIsRefused(t *testing.T) {
	f := newBridgeFixture(t, bound())
	f.markPaid()
	ctx := context.Background()
	if _, err := f.s.HandleStripeEvent(ctx, f.paidEvent("in_other", "")); !faults.IsPermanent(err) {
		t.Fatalf("unlinked payment: %v", err)
	}
	if _, err := f.s.HandleStripeEvent(ctx, f.paidEvent(f.si.ID, "acct_other")); !faults.IsPermanent(err) {
		t.Fatalf("wrong account: %v", err)
	}
	if posts, _ := f.m4.snapshot(); posts != 0 {
		t.Fatalf("refused events reached M4 %d times", posts)
	}
}

func TestUnboundCustomerIsANoOpNotAFault(t *testing.T) {
	f := newBridgeFixture(t, unbound())
	if f.si.Metadata[MetaM4GrantID] != "" {
		t.Fatal("unbound customer must not be stamped")
	}
	f.markPaid()
	ctx := context.Background()
	before := refillCount(refillUnbound)

	if handler, err := f.s.HandleStripeEvent(ctx, f.paidEvent(f.si.ID, "")); err != nil || handler != HandlerPaymentStatus {
		t.Fatalf("stripe paid event: %q, %v", handler, err)
	}
	if _, err := f.s.HandleOpenMeterNotification(ctx, notificationFor(t, f.inv.ID, "invoice.updated")); err != nil {
		t.Fatal(err)
	}
	// Not an M4 tenant, so not held to the M4 payment-source check either.
	if _, err := f.s.HandleStripeEvent(ctx, f.paidEvent("in_other", "")); err != nil {
		t.Fatalf("unbound customer was held to the M4 source check: %v", err)
	}
	if posts, _ := f.m4.snapshot(); posts != 0 {
		t.Fatalf("unbound customer reached M4 %d times", posts)
	}
	if got := refillCount(refillUnbound) - before; got < 2 {
		t.Fatalf("unbound metric moved by %v", got)
	}
}

// The Stripe read is only a tripwire for an unbound customer: without the
// bridge its paid invoice would never touch Stripe, so a Stripe outage or an
// unresolvable target must not turn into a fault.
func TestUnboundCustomerIgnoresStripeFailures(t *testing.T) {
	f := newBridgeFixture(t, unbound())
	f.markPaid()
	f.sc.FailNext("/v1/invoices/"+f.si.ID, 10)
	if _, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil {
		t.Fatalf("stripe outage faulted an unbound customer: %v", err)
	}

	f.rebind(openmeter.Metadata{"stripe_livemode": "false", "stripe_charge_model": "direct"})
	if _, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil {
		t.Fatalf("unresolvable target faulted an unbound customer: %v", err)
	}
	if posts, _ := f.m4.snapshot(); posts != 0 {
		t.Fatalf("unbound customer reached M4 %d times", posts)
	}
}

func TestGrantBindingMismatchIsPermanent(t *testing.T) {
	cases := map[string]struct {
		atDraft, atPaid openmeter.Metadata
	}{
		"rebound to another grant": {bound(), openmeter.Metadata{MetaM4GrantID: "grant_b", "stripe_livemode": "false"}},
		"unbound after freezing":   {bound(), unbound()},
		"bound after drafting":     {unbound(), bound()},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newBridgeFixture(t, tc.atDraft)
			f.markPaid()
			f.rebind(tc.atPaid)
			_, err := f.s.DriveInvoice(context.Background(), &f.inv)
			if !faults.IsPermanent(err) || faults.Reason(err) != "m4_grant_mismatch" {
				t.Fatalf("got %v, want m4_grant_mismatch", err)
			}
			if posts, _ := f.m4.snapshot(); posts != 0 {
				t.Fatalf("mismatch reached M4 %d times", posts)
			}
		})
	}
}

func TestPaymentAmountsAndStates(t *testing.T) {
	t.Run("zero amount moves no funds", func(t *testing.T) {
		f := newBridgeFixture(t, bound())
		f.markPaid()
		f.sc.SetInvoiceAmountPaid(f.si.ID, 0)
		if _, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil {
			t.Fatal(err)
		}
		if posts, _ := f.m4.snapshot(); posts != 0 {
			t.Fatalf("zero invoice reached M4 %d times", posts)
		}
	})
	t.Run("partial payment credits amount_paid", func(t *testing.T) {
		f := newBridgeFixture(t, bound())
		f.markPaid()
		f.sc.SetInvoiceAmountPaid(f.si.ID, 1999)
		if _, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil {
			t.Fatal(err)
		}
		if _, ledger := f.m4.snapshot(); ledger["invoice-grant:v1:sbx:om:"+f.inv.ID] != "grant_a 19.99" {
			t.Fatalf("ledger %v", ledger)
		}
	})
	for _, status := range []string{"void", "open", "uncollectible"} {
		t.Run("stripe "+status+" is refused", func(t *testing.T) {
			f := newBridgeFixture(t, bound())
			f.markPaid()
			f.sc.SetInvoiceStatus(f.si.ID, status)
			if _, err := f.s.DriveInvoice(context.Background(), &f.inv); !faults.IsPermanent(err) {
				t.Fatalf("OpenMeter paid but Stripe %s: %v", status, err)
			}
			if posts, _ := f.m4.snapshot(); posts != 0 {
				t.Fatalf("unpaid invoice reached M4 %d times", posts)
			}
		})
	}
	t.Run("openmeter voided is not refilled", func(t *testing.T) {
		f := newBridgeFixture(t, bound())
		f.inv.Status = openmeter.StatusVoided
		f.inv.StatusDetails.ExtendedStatus = "voided"
		f.inv.ExternalIDs.Invoicing = f.si.ID
		if handler, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil || handler != HandlerNoop {
			t.Fatalf("voided invoice: %q, %v", handler, err)
		}
		if posts, _ := f.m4.snapshot(); posts != 0 {
			t.Fatalf("voided invoice reached M4 %d times", posts)
		}
	})
	t.Run("bridge off keeps the plain lifecycle", func(t *testing.T) {
		f := newBridgeFixture(t, bound())
		f.markPaid()
		f.s.SetPaymentBridge(nil)
		if handler, err := f.s.DriveInvoice(context.Background(), &f.inv); err != nil || handler != HandlerNoop {
			t.Fatalf("disabled bridge: %q, %v", handler, err)
		}
	})
}

func TestPrepaidFlaggedStripeObjectsAreRefused(t *testing.T) {
	for _, flag := range []string{"pymthouse_topup", "pymthouse_auto_topup"} {
		t.Run("invoice "+flag, func(t *testing.T) {
			f := newBridgeFixture(t, bound())
			f.markPaid()
			f.sc.SetInvoiceMetadata(f.si.ID, flag, "1")
			_, err := f.s.HandleOpenMeterNotification(context.Background(), notificationFor(t, f.inv.ID, "invoice.updated"))
			if !faults.IsPermanent(err) || faults.Reason(err) != "m4_prepaid_crossover" {
				t.Fatalf("got %v, want m4_prepaid_crossover", err)
			}
			if posts, _ := f.m4.snapshot(); posts != 0 {
				t.Fatalf("prepaid object reached M4 %d times", posts)
			}
		})
		t.Run("event "+flag, func(t *testing.T) {
			f := newBridgeFixture(t, bound())
			f.markPaid()
			event := fmt.Sprintf(`{"id":"evt_paid","type":"invoice.paid","livemode":false,"data":{"object":{"id":%q,"metadata":{"openmeter_invoice_id":%q,%q:"1"}}}}`,
				f.si.ID, f.inv.ID, flag)
			_, err := f.s.HandleStripeEvent(context.Background(), []byte(event))
			if !faults.IsPermanent(err) || faults.Reason(err) != "m4_prepaid_crossover" {
				t.Fatalf("got %v, want m4_prepaid_crossover", err)
			}
			if triggers := f.om.triggersFor(f.inv.ID); len(triggers) != 0 {
				t.Fatalf("refused event still moved OpenMeter: %v", triggers)
			}
		})
	}
}
