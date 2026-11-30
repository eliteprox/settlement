package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pymthouse/settlement/internal/config"
	"github.com/pymthouse/settlement/internal/dedupe"
	"github.com/pymthouse/settlement/internal/events"
	"github.com/pymthouse/settlement/internal/lifecycle"
	"github.com/pymthouse/settlement/internal/openmeter"
	"github.com/pymthouse/settlement/internal/stripe"
	"github.com/pymthouse/settlement/internal/stripefake"
)

// reconcileOpenMeter serves the slice of OpenMeter the paid-refill sweep and
// the Stripe payment handler touch.
type reconcileOpenMeter struct {
	mu        sync.Mutex
	invoices  map[string]openmeter.Invoice
	customers map[string]openmeter.Metadata
	gets      map[string]int
	lists     []url.Values
}

func (f *reconcileOpenMeter) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/billing/invoices", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		q := r.URL.Query()
		f.lists = append(f.lists, q)
		var items []openmeter.Invoice
		for _, inv := range f.invoices {
			for _, status := range q["statuses"] {
				if inv.Status == status {
					items = append(items, inv)
				}
			}
		}
		if q.Get("orderBy") == "updatedAt" && q.Get("order") == "DESC" {
			sort.Slice(items, func(i, j int) bool { return items[i].UpdatedAt.After(items[j].UpdatedAt) })
		}
		var size, page int
		_, _ = fmt.Sscan(q.Get("pageSize"), &size)
		_, _ = fmt.Sscan(q.Get("page"), &page)
		start := min((page-1)*size, len(items))
		items = items[start:min(start+size, len(items))]
		_ = json.NewEncoder(w).Encode(openmeter.InvoiceList{Page: page, PageSize: size, Items: items})
	})
	mux.HandleFunc("GET /api/v1/billing/invoices/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.gets[r.PathValue("id")]++
		inv, ok := f.invoices[r.PathValue("id")]
		if !ok {
			http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(inv)
	})
	mux.HandleFunc("GET /api/v1/customers/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": f.customers[r.PathValue("id")]})
	})
	// The invoice is already paid: OpenMeter answers a repeated trigger 409.
	mux.HandleFunc("POST /api/v1/apps/custom-invoicing/{id}/payment/status", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"message":"already applied"}`, http.StatusConflict)
	})
	return mux
}

// reconcileM4 is an M4 operation ledger that can be taken down.
type reconcileM4 struct {
	mu     sync.Mutex
	down   bool
	posts  int
	ledger map[string]string
}

func (f *reconcileM4) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Ref    string                            `json:"operation_ref"`
		Amount struct{ Amount, Currency string } `json:"amount"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.posts++
	if f.down {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	grant := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/clearinghouse/tenants/"), "/grant/top-up")
	if _, seen := f.ledger[body.Ref]; !seen {
		f.ledger[body.Ref] = grant + " " + body.Amount.Amount
	}
	w.WriteHeader(http.StatusNoContent)
}

func (f *reconcileM4) state() (int, map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]string{}
	for k, v := range f.ledger {
		out[k] = v
	}
	return f.posts, out
}

func TestReconcileCompletesARefillThatExhaustedLiveRetries(t *testing.T) {
	now := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()
	sandbox := false

	om := &reconcileOpenMeter{invoices: map[string]openmeter.Invoice{}, customers: map[string]openmeter.Metadata{}, gets: map[string]int{}}
	omServer := httptest.NewServer(om.handler())
	defer omServer.Close()
	fakeStripe := stripefake.New(stripefake.Config{})
	stripeServer := httptest.NewServer(fakeStripe.Handler())
	defer stripeServer.Close()
	m4 := &reconcileM4{down: true, ledger: map[string]string{}}
	m4Server := httptest.NewServer(m4)
	defer m4Server.Close()

	stripeCfg := config.Stripe{
		APIBase: stripeServer.URL, SecretKey: "sk_test_live", SandboxSecretKey: "sk_test_sbx",
		Timeout: 5 * time.Second, DefaultChargeModel: config.ChargeModelPlatform,
		ConnectAccountMetadataKey: "stripe_connect_account_id", ChargeModelMetadataKey: "stripe_charge_model",
		CustomerMetadataKey: "stripe_customer_id", LivemodeMetadataKey: "stripe_livemode",
	}
	sc := stripe.New(stripeCfg)
	omClient := openmeter.New(config.OpenMeter{BaseURL: omServer.URL, Timeout: 5 * time.Second})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	settler := lifecycle.New(omClient, sc, stripeCfg, log)
	bridge := &config.PaymentBridge{PrivateURL: m4Server.URL, Token: "tok", RefillLookback: 7 * 24 * time.Hour}
	settler.SetPaymentBridge(bridge)

	// paid adds a paid OpenMeter invoice whose Stripe invoice froze grant.
	paid := func(id, customer, grant string, updated time.Time) string {
		params := url.Values{"currency": {"usd"}, "metadata[openmeter_invoice_id]": {id}}
		if grant != "" {
			params.Set("metadata[m4_grant_id]", grant)
		}
		opts := stripe.RequestOptions{Livemode: &sandbox}
		si, err := sc.CreateInvoice(ctx, params, opts)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sc.CreateInvoiceItem(ctx, url.Values{"invoice": {si.ID}, "amount": {"4250"}, "currency": {"usd"}}, opts); err != nil {
			t.Fatal(err)
		}
		fakeStripe.SetInvoiceStatus(si.ID, "paid")
		om.mu.Lock()
		defer om.mu.Unlock()
		om.invoices[id] = openmeter.Invoice{
			ID: id, Currency: "USD", Status: openmeter.StatusPaid,
			StatusDetails: openmeter.StatusDetails{ExtendedStatus: "paid"},
			Customer:      openmeter.Customer{ID: customer},
			ExternalIDs:   openmeter.ExternalIDs{Invoicing: si.ID},
			UpdatedAt:     updated,
		}
		return si.ID
	}
	om.mu.Lock()
	om.customers["cus_bound"] = openmeter.Metadata{lifecycle.MetaM4GrantID: "grant_a", "stripe_livemode": "false"}
	om.customers["cus_plain"] = openmeter.Metadata{"stripe_livemode": "false"}
	om.mu.Unlock()
	stripeID := paid("inv_recent", "cus_bound", "grant_a", now.Add(-time.Hour))
	paid("inv_in_flight", "cus_bound", "grant_a", now.Add(-time.Minute))
	paid("inv_unbound", "cus_plain", "", now.Add(-2*time.Hour))
	paid("inv_expired", "cus_bound", "grant_a", now.Add(-8*24*time.Hour))

	// Live path: Stripe's paid webhook arrives while M4 is down. The retry
	// budget runs out and the event is parked; OpenMeter already says paid.
	dlq := &fakeDLQ{}
	runner, halted := testRunner(t, settler, dedupe.NewMemory(time.Hour), dlq, nil)
	msg := eventMessage(events.SourceStripe, "evt_paid")
	msg.Value = []byte(fmt.Sprintf(`{"id":"evt_paid","type":"invoice.paid","livemode":false,"data":{"object":{"id":%q,"metadata":{"openmeter_invoice_id":"inv_recent"}}}}`, stripeID))
	runner.process(ctx, msg)
	if dlq.count() != 1 || *halted {
		t.Fatalf("expected the exhausted refill to be parked: dlq=%d halted=%t", dlq.count(), *halted)
	}
	if posts, ledger := m4.state(); posts != 3 || len(ledger) != 0 {
		t.Fatalf("live attempts: %d posts, ledger %v", posts, ledger)
	}

	// M4 recovers. The sweep finds the paid invoice and completes the refill;
	// a second sweep replays it into the same ledger entry.
	m4.mu.Lock()
	m4.down = false
	m4.mu.Unlock()
	reconciler := NewReconciler(config.Worker{ReconcileMinAge: 10 * time.Minute, ReconcilePageSize: 2, PaymentBridge: bridge}, log, omClient, settler)
	reconciler.now = func() time.Time { return now }
	for range 2 {
		if err := reconciler.Sweep(ctx); err != nil {
			t.Fatal(err)
		}
	}

	_, ledger := m4.state()
	if want := map[string]string{"invoice-grant:v1:sbx:om:inv_recent": "grant_a 42.50"}; fmt.Sprint(ledger) != fmt.Sprint(want) {
		t.Fatalf("ledger %v, want %v", ledger, want)
	}
	om.mu.Lock()
	defer om.mu.Unlock()
	if om.gets["inv_unbound"] == 0 {
		t.Fatal("sweep never considered the unbound paid invoice")
	}
	if om.gets["inv_expired"] != 0 || om.gets["inv_in_flight"] != 0 {
		t.Fatalf("sweep loaded invoices outside its window: %v", om.gets)
	}
	var paidLists int
	for _, q := range om.lists {
		if q.Get("statuses") == openmeter.StatusPaid {
			paidLists++
			if q.Get("orderBy") != "updatedAt" || q.Get("order") != "DESC" {
				t.Fatalf("paid listing is not newest-first: %v", q)
			}
		}
	}
	// Two pages per sweep: the second ends at the lookback edge.
	if paidLists != 4 {
		t.Fatalf("paid listing calls = %d, want 4", paidLists)
	}
}

func TestReconcileLeavesPaidInvoicesAloneWithoutTheBridge(t *testing.T) {
	om := &reconcileOpenMeter{invoices: map[string]openmeter.Invoice{}, customers: map[string]openmeter.Metadata{}, gets: map[string]int{}}
	omServer := httptest.NewServer(om.handler())
	defer omServer.Close()
	omClient := openmeter.New(config.OpenMeter{BaseURL: omServer.URL, Timeout: 5 * time.Second})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	settler := lifecycle.New(omClient, stripe.New(config.Stripe{}), config.Stripe{}, log)
	reconciler := NewReconciler(config.Worker{ReconcileMinAge: 10 * time.Minute, ReconcilePageSize: 2}, log, omClient, settler)
	if err := reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, q := range om.lists {
		if q.Get("statuses") == openmeter.StatusPaid {
			t.Fatalf("bridge off but the sweep listed paid invoices: %v", q)
		}
	}
}
