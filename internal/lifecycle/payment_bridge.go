package lifecycle

import (
	"context"
	"fmt"
	"strings"

	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/m4"
	"github.com/pymthouse/settlement/internal/metrics"
	"github.com/pymthouse/settlement/internal/openmeter"
	"github.com/pymthouse/settlement/internal/stripe"
)

// Metadata flags pymthouse sets on prepaid top-up Stripe objects (Checkout
// sessions, PaymentIntents and invoices). Prepaid money funds the grant or an
// allocation through pymthouse under prepaid-* operation refs; a usage
// invoice refill must never credit it a second time.
var prepaidMetadataFlags = []string{"pymthouse_topup", "pymthouse_auto_topup"}

// refusePrepaid rejects a Stripe object carrying a prepaid flag.
func refusePrepaid(invoiceID, stripeObjectID string, metadata map[string]string) error {
	for _, flag := range prepaidMetadataFlags {
		if strings.TrimSpace(metadata[flag]) != "" {
			return faults.Permanentf("m4_prepaid_crossover",
				"stripe object %s for invoice %s carries prepaid flag %s; prepaid payments never refill a grant from a usage invoice",
				stripeObjectID, invoiceID, flag)
		}
	}
	return nil
}

// Outcomes of a refill that is not a fault, for M4GrantRefills.
const (
	refillRefilled = "refilled"
	refillUnbound  = "unbound"
	refillZero     = "zero_amount"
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

// refillPaidInvoice credits a paid usage invoice's grant in M4.
//
// The owner rule: a paid past-usage invoice refills the tenant GRANT only,
// never a user allocation. The grant is the one frozen on the Stripe invoice
// at draft time, and it must still equal the customer's current binding.
// A customer with no binding on either side is not an M4 tenant; the refill is
// a no-op, not a fault.
func (s *Settler) refillPaidInvoice(ctx context.Context, inv *openmeter.Invoice) error {
	current, err := s.currentGrant(ctx, inv)
	if err != nil {
		return err
	}
	if current == "" {
		return s.checkUnboundRefill(ctx, inv)
	}
	if inv.ExternalIDs.Invoicing == "" {
		return faults.Permanentf("invalid_m4_invoice", "paid invoice %s has no linked Stripe invoice", inv.ID)
	}

	tgt, err := s.resolveTarget(ctx, inv)
	if err != nil {
		return err
	}
	paid, err := s.stripe.GetInvoice(ctx, inv.ExternalIDs.Invoicing, tgt.requestOptions(""))
	if err != nil {
		return classify("stripe_invoice_unreadable", fmt.Errorf("read Stripe payment for %s: %w", inv.ID, err))
	}
	if err := refusePrepaid(inv.ID, paid.ID, paid.Metadata); err != nil {
		return err
	}
	frozen := frozenGrant(paid)
	if frozen != current {
		return grantMismatch(inv, frozen, current)
	}
	if err := verifyPaidUsageInvoice(inv, paid, tgt); err != nil {
		return err
	}

	if paid.AmountPaid == 0 {
		metrics.M4GrantRefills.WithLabelValues(refillZero).Inc()
		return nil
	}
	ref, err := m4.InvoiceGrantRef(tgt.Livemode, inv.ID)
	if err != nil {
		return faults.Wrap("invalid_m4_invoice", err)
	}
	// amount_paid is gross: it includes any tax Stripe collected.
	if err := s.grants.TopUpGrant(ctx, frozen, ref, paid.AmountPaid); err != nil {
		return err
	}
	metrics.M4GrantRefills.WithLabelValues(refillRefilled).Inc()
	s.log.Info("refilled m4 grant",
		"invoice_id", inv.ID, "stripe_invoice", paid.ID, "m4_grant_id", frozen,
		"operation_ref", ref, "amount_paid_minor", paid.AmountPaid)
	return nil
}

// checkUnboundRefill handles a paid invoice whose customer has no binding.
//
// Without the bridge such an invoice never touches Stripe at payment time, so
// the Stripe read here is only a tripwire for an invoice that froze a grant
// before its customer was unbound: a successful read showing a frozen grant
// is a mismatch, and anything else, a failed read included, is the no-op.
func (s *Settler) checkUnboundRefill(ctx context.Context, inv *openmeter.Invoice) error {
	if inv.ExternalIDs.Invoicing != "" {
		frozen, err := s.readFrozenGrant(ctx, inv)
		if err != nil {
			s.log.Warn("could not check unbound paid invoice for a frozen m4 grant",
				"invoice_id", inv.ID, "stripe_invoice", inv.ExternalIDs.Invoicing, "error", err)
		} else if frozen != "" {
			return grantMismatch(inv, frozen, "")
		}
	}
	metrics.M4GrantRefills.WithLabelValues(refillUnbound).Inc()
	s.log.Info("paid invoice has no m4 grant binding; nothing to refill",
		"invoice_id", inv.ID, "openmeter_customer", inv.Customer.ID)
	return nil
}

func (s *Settler) readFrozenGrant(ctx context.Context, inv *openmeter.Invoice) (string, error) {
	tgt, err := s.resolveTarget(ctx, inv)
	if err != nil {
		return "", err
	}
	paid, err := s.stripe.GetInvoice(ctx, inv.ExternalIDs.Invoicing, tgt.requestOptions(""))
	if err != nil {
		return "", err
	}
	return frozenGrant(paid), nil
}

func grantMismatch(inv *openmeter.Invoice, frozen, current string) error {
	return faults.Permanentf("m4_grant_mismatch",
		"invoice %s froze m4 grant %q but its customer is now bound to %q", inv.ID, frozen, current)
}

// verifyPaidUsageInvoice checks the Stripe invoice is the one settlement
// raised for inv, in its plane, in USD, and confirmed paid by Stripe.
func verifyPaidUsageInvoice(inv *openmeter.Invoice, paid *stripe.Invoice, tgt target) error {
	if !strings.EqualFold(inv.Currency, "USD") {
		return faults.Permanentf("invalid_m4_invoice", "invoice %s requires a linked USD Stripe invoice", inv.ID)
	}
	if paid.ID != inv.ExternalIDs.Invoicing || paid.Metadata[MetaInvoiceID] != inv.ID ||
		paid.Livemode != tgt.Livemode || !strings.EqualFold(paid.Currency, "USD") || paid.Status != "paid" || paid.AmountPaid < 0 {
		return faults.Permanentf("invalid_m4_payment", "Stripe has not confirmed the linked USD payment for %s", inv.ID)
	}
	return nil
}

// verifyRefillSource checks, before a paid event moves a bound customer's
// invoice, that the event is about the Stripe invoice settlement raised for it
// on the account it was raised on. An unbound customer is not an M4 tenant and
// keeps the plain lifecycle.
func (s *Settler) verifyRefillSource(ctx context.Context, inv *openmeter.Invoice, event stripeWebhookEvent) (string, error) {
	current, err := s.currentGrant(ctx, inv)
	if err != nil {
		return HandlerPaymentStatus, fmt.Errorf("resolve invoice %s m4 grant: %w", inv.ID, err)
	}
	if current == "" {
		return HandlerPaymentStatus, nil
	}
	if err := refusePrepaid(inv.ID, event.Data.Object.ID, event.Data.Object.Metadata); err != nil {
		return HandlerNoop, err
	}
	if inv.ExternalIDs.Invoicing == "" {
		return HandlerPaymentStatus, fmt.Errorf("invoice %s has no Stripe invoice mapping yet", inv.ID)
	}
	tgt, err := s.resolveTarget(ctx, inv)
	if err != nil {
		return HandlerPaymentStatus, err
	}
	if event.Data.Object.ID != inv.ExternalIDs.Invoicing || event.Account != tgt.requestOptions("").Account {
		return HandlerNoop, faults.Permanentf("invoice_source_mismatch", "incorrect Stripe payment source for invoice %s", inv.ID)
	}
	return HandlerPaymentStatus, nil
}
