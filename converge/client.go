package converge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"routequill/neighbor"
)

func bounded(r *http.Request, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), timeout)
}

type Client struct {
	http *http.Client
}

func NewClient(socket string) Client {
	d := net.Dialer{Timeout: 2 * time.Second}
	httpClient := &http.Client{
		Timeout: 13 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return d.DialContext(ctx, "unix", socket)
		}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return Client{http: httpClient}
}

func (c Client) Get(ctx context.Context, path string, into any) error {
	return c.exchange(ctx, http.MethodGet, path, nil, into)
}

func (c Client) Post(ctx context.Context, path string, value, into any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return c.exchange(ctx, http.MethodPost, path, bytes.NewReader(b), into)
}

func (c Client) exchange(ctx context.Context, method, path string, body io.Reader, into any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://routequill.local"+path, body)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	reply, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		var f Failure
		if err := neighbor.DecodeJSON(reply.Body, 16<<10, &f); err != nil {
			return fmt.Errorf("control returned %s", reply.Status)
		}
		return fmt.Errorf("control returned %s: %s", reply.Status, f.Error)
	}
	return neighbor.DecodeJSON(reply.Body, 64<<20, into)
}
