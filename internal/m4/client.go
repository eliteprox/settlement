package m4

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/pymthouse/settlement/internal/faults"
	"github.com/pymthouse/settlement/internal/metrics"
	"github.com/pymthouse/settlement/internal/money"
)

// Client calls the M4 clearinghouse admin routes on the private listener.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// New builds a client for the private listener at baseURL (an origin with no
// path) authenticated with the clearinghouse admin token.
func New(baseURL, token string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http: &http.Client{
			Timeout: 10 * time.Second,
			// The admin token must never follow a redirect to another origin.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// ValidGrantID reports whether id is safe to use as a grant path segment.
func ValidGrantID(id string) bool {
	return id != "" && id != "." && id != ".." && len(id) <= MaxRefLength &&
		!strings.ContainsAny(id, "/\\?#%") && strings.IndexFunc(id, unicode.IsControl) < 0
}

// TopUpGrant credits amountMinor US cents to a tenant grant.
//
// M4 records the command by principal, verb, operation reference and payload,
// and answers a repeated reference with its first answer. A lost response, a
// duplicate event or a reconciliation replay therefore resends the identical
// command and is safe.
//
// A 4xx other than 408/429 is permanent: M4 has refused this exact command
// and will refuse it again.
func (c *Client) TopUpGrant(ctx context.Context, grantID, ref string, amountMinor int64) (err error) {
	start := time.Now()
	defer func() { metrics.ObserveUpstream("m4", "grant_top_up", start, err) }()

	if !ValidGrantID(grantID) {
		return faults.Permanentf("invalid_m4_grant", "grant id %q is not a valid path segment", grantID)
	}
	data, err := json.Marshal(map[string]any{
		"operation_ref": ref,
		"amount":        map[string]string{"amount": money.FromMinorUnits(amountMinor, "USD"), "currency": "USD"},
	})
	if err != nil {
		return err
	}
	endpoint := c.baseURL + "/v1/clearinghouse/tenants/" + url.PathEscape(grantID) + "/grant/top-up"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("m4 grant top-up %s: %w", ref, err)
	}
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return fmt.Errorf("m4 grant top-up %s returned HTTP %d", ref, resp.StatusCode)
	default:
		return faults.Permanentf("m4_rejected", "m4 grant top-up %s returned HTTP %d", ref, resp.StatusCode)
	}
}
