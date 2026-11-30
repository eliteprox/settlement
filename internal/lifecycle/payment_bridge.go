package lifecycle

import (
	"context"
	"fmt"
	"strings"

	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/m4"
	"github.com/pymthouse/settlement/internal/openmeter"
)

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
	if inv.ID == "" || inv.Customer.ID == "" || !m4.ValidGrantID(grant) ||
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
	ref, err := m4.InvoiceGrantRef(tgt.Livemode, inv.ID)
	if err != nil {
		return faults.Wrap("invalid_m4_invoice", err)
	}
	return s.grants.TopUpGrant(ctx, grant, ref, paid.AmountPaid)
}
