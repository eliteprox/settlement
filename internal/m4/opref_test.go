package m4

import (
	"strings"
	"testing"
)

func TestInvoiceGrantRefIsNamespacedByPlane(t *testing.T) {
	cases := map[bool]string{
		true:  "invoice-grant:v1:live:om:01JINVOICE",
		false: "invoice-grant:v1:sbx:om:01JINVOICE",
	}
	for livemode, want := range cases {
		got, err := InvoiceGrantRef(livemode, "01JINVOICE")
		if err != nil || got != want {
			t.Fatalf("livemode=%t: got %q, %v; want %q", livemode, got, err, want)
		}
	}
}

// The vectors below are the shared contract with pymthouse: both sides must
// produce these exact strings. They were computed independently with
// Python's hashlib/base64, not with this package.
func TestOperationRefHashFallbackVectors(t *testing.T) {
	cases := []struct {
		name            string
		kind            Kind
		plane           Plane
		scope, id, want string
	}{
		{
			name: "exactly 200 bytes stays readable",
			kind: KindInvoiceGrant, plane: PlaneLive, scope: "om", id: strings.Repeat("a", 175),
			want: "invoice-grant:v1:live:om:" + strings.Repeat("a", 175),
		},
		{
			name: "201 bytes is hashed",
			kind: KindInvoiceGrant, plane: PlaneLive, scope: "om", id: strings.Repeat("a", 176),
			want: "invoice-grant:v1:h:GCocnH3588pOYxRluK0xlnSoabk0sfqmkb_29jjkijA",
		},
		{
			name: "pymthouse kind hashes the same way",
			kind: KindPrepaidAlloc, plane: PlaneSandbox, scope: "tenant_42", id: strings.Repeat("x", 200),
			want: "prepaid-alloc:v1:h:hQDuhaVfJyMhX9oSl49h6CHkdAXFjYPVMEewtJ3otZ8",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := OperationRef(tc.kind, tc.plane, tc.scope, tc.id)
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
			if len(got) > MaxRefLength {
				t.Fatalf("ref is %d bytes", len(got))
			}
		})
	}
}

func TestOperationRefLengthIsMeasuredInUTF8Bytes(t *testing.T) {
	// "owner-grant:v1:live:om:" is 23 bytes; 89 two-byte runes add 178, so the
	// full ref is 201 bytes but only 112 characters. Measuring characters
	// would leave it unhashed.
	got, err := OperationRef(KindOwnerGrant, PlaneLive, "om", strings.Repeat("é", 89))
	if err != nil || !strings.HasPrefix(got, "owner-grant:v1:h:") {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestOperationRefRejectsInvalidComponents(t *testing.T) {
	cases := map[string]func() (string, error){
		"unknown kind":     func() (string, error) { return OperationRef("refund", PlaneLive, "om", "x") },
		"unknown plane":    func() (string, error) { return OperationRef(KindInvoiceGrant, "sandbox", "om", "x") },
		"empty scope":      func() (string, error) { return OperationRef(KindInvoiceGrant, PlaneLive, "", "x") },
		"empty id":         func() (string, error) { return OperationRef(KindInvoiceGrant, PlaneLive, "om", "") },
		"colon in id":      func() (string, error) { return OperationRef(KindInvoiceGrant, PlaneLive, "om", "a:b") },
		"colon in scope":   func() (string, error) { return OperationRef(KindInvoiceGrant, PlaneLive, "o:m", "x") },
		"control in id":    func() (string, error) { return OperationRef(KindInvoiceGrant, PlaneLive, "om", "a\nb") },
		"control in scope": func() (string, error) { return OperationRef(KindInvoiceGrant, PlaneLive, "o\x00m", "x") },
	}
	for name, build := range cases {
		if ref, err := build(); err == nil {
			t.Errorf("%s: accepted %q", name, ref)
		}
	}
}
