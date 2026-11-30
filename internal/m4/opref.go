// Package m4 is settlement's side of the M4 clearinghouse admin contract:
// the operation reference format shared with pymthouse, and the grant top-up
// call that refills a tenant grant after a paid usage invoice.
package m4

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strings"
	"unicode"
)

// Kind names the money movement an operation reference belongs to. Every
// writer to the M4 admin namespace picks a distinct kind, so a ref minted by
// one flow can never be answered with another flow's ledger entry.
type Kind string

// The kinds in the shared contract. Settlement only mints KindInvoiceGrant;
// the rest are pymthouse's and are listed so validation rejects anything else.
const (
	KindPrepaidGrant Kind = "prepaid-grant"
	KindPrepaidAlloc Kind = "prepaid-alloc"
	KindOwnerGrant   Kind = "owner-grant"
	KindInvoiceGrant Kind = "invoice-grant"
)

// Plane separates live money from sandbox money inside one ref namespace.
type Plane string

// The two planes.
const (
	PlaneLive    Plane = "live"
	PlaneSandbox Plane = "sbx"
)

// PlaneFor maps a Stripe livemode flag to its plane token.
func PlaneFor(livemode bool) Plane {
	if livemode {
		return PlaneLive
	}
	return PlaneSandbox
}

const (
	refVersion = "v1"
	// MaxRefLength is the longest ref, in UTF-8 bytes, sent unhashed.
	MaxRefLength = 200
	// scopeOpenMeter is the invoice-grant scope: the id is an OpenMeter invoice id.
	scopeOpenMeter = "om"
)

// OperationRef builds `<kind>:v1:<plane>:<scope>:<id>`. When that exceeds
// MaxRefLength UTF-8 bytes it becomes
// `<kind>:v1:h:<base64url-no-padding(sha256(full unhashed ref))>`.
func OperationRef(kind Kind, plane Plane, scope, id string) (string, error) {
	switch kind {
	case KindPrepaidGrant, KindPrepaidAlloc, KindOwnerGrant, KindInvoiceGrant:
	default:
		return "", fmt.Errorf("m4 operation ref: unknown kind %q", kind)
	}
	switch plane {
	case PlaneLive, PlaneSandbox:
	default:
		return "", fmt.Errorf("m4 operation ref: unknown plane %q", plane)
	}
	for name, value := range map[string]string{"scope": scope, "id": id} {
		if value == "" {
			return "", fmt.Errorf("m4 operation ref: empty %s", name)
		}
		if strings.ContainsRune(value, ':') || strings.IndexFunc(value, unicode.IsControl) >= 0 {
			return "", fmt.Errorf("m4 operation ref: %s %q contains ':' or a control character", name, value)
		}
	}

	full := string(kind) + ":" + refVersion + ":" + string(plane) + ":" + scope + ":" + id
	if len(full) <= MaxRefLength {
		return full, nil
	}
	sum := sha256.Sum256([]byte(full))
	return string(kind) + ":" + refVersion + ":h:" + base64.RawURLEncoding.EncodeToString(sum[:]), nil
}

// InvoiceGrantRef is the only ref settlement mints:
// `invoice-grant:v1:<live|sbx>:om:<OpenMeter invoice id>`.
func InvoiceGrantRef(livemode bool, openMeterInvoiceID string) (string, error) {
	return OperationRef(KindInvoiceGrant, PlaneFor(livemode), scopeOpenMeter, openMeterInvoiceID)
}
