package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/money"
	"github.com/pymthouse/settlement/internal/openmeter"
)

var m4HTTP = &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (s *Settler) refillAfterTransition(ctx context.Context, invoiceID, trigger string) error {
	if s.bridge == nil || trigger != openmeter.TriggerPaid {
		return nil
	}
	// Even a conflict ("already applied") can represent a different terminal state.
	inv, err := s.om.GetInvoice(ctx, invoiceID)
	if err != nil {
		return fmt.Errorf("reload paid invoice: %w", err)
	}
	if inv.Status != openmeter.StatusPaid {
		return fmt.Errorf("invoice %s is not confirmed paid", invoiceID)
	}
	return s.refillPaidInvoice(ctx, inv)
}

func (s *Settler) refillPaidInvoice(ctx context.Context, inv *openmeter.Invoice) error {
	tgt, err := s.resolveTarget(ctx, inv)
	if err != nil {
		return err
	}
	plane := "sandbox"
	if tgt.Livemode {
		plane = "live"
	}
	grant := inv.Metadata.Get("m4_grant_id")
	if inv.ID == "" || inv.Customer.ID == "" || grant == "" || grant == "." || grant == ".." || len(grant) > 200 ||
		strings.ContainsAny(grant, "/\\?#%") || strings.IndexFunc(grant, unicode.IsControl) >= 0 ||
		s.bridge.CustomerGrants[plane+":"+inv.Customer.ID] != grant {
		return faults.Permanentf("invalid_m4_grant", "invoice %s requires a matching frozen grant and customer binding", inv.ID)
	}
	if inv.ExternalIDs.Invoicing == "" || !strings.EqualFold(inv.Currency, "USD") {
		return faults.Permanentf("invalid_m4_invoice", "invoice %s requires a linked USD Stripe invoice", inv.ID)
	}
	paid, err := s.stripe.GetInvoice(ctx, inv.ExternalIDs.Invoicing, tgt.requestOptions(""))
	if err != nil {
		return fmt.Errorf("read Stripe payment for %s: %w", inv.ID, err)
	}
	if paid.ID != inv.ExternalIDs.Invoicing || paid.Metadata[MetaInvoiceID] != inv.ID ||
		paid.Livemode != tgt.Livemode || !strings.EqualFold(paid.Currency, "USD") || paid.Status != "paid" || paid.AmountPaid < 0 {
		return faults.Permanentf("invalid_m4_payment", "Stripe has not confirmed the linked USD payment for %s", inv.ID)
	}
	if paid.AmountPaid == 0 {
		return nil
	}
	// M4 persists the command by principal, verb, operation reference and payload.
	// A lost response, duplicate Stripe event or independent OpenMeter event replays the same command.
	data, err := json.Marshal(map[string]any{
		"operation_ref": inv.ID,
		"amount":        map[string]string{"amount": money.FromMinorUnits(paid.AmountPaid, "USD"), "currency": "USD"},
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.bridge.PrivateURL+"/v1/clearinghouse/tenants/"+url.PathEscape(grant)+"/grant/top-up", bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.bridge.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := m4HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("refill grant for invoice %s: %w", inv.ID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("grant refill for invoice %s returned HTTP %d", inv.ID, resp.StatusCode)
	}
	return nil
}
