// Package httpx provides a small shared HTTP helper for connectors:
// per-endpoint rate limiting and bounded retry with exponential backoff
// for transient failures (HTTP 429 and 5xx, and network errors).
//
// Connectors are responsible for authentication, request construction
// and response decoding; this package handles the transport concerns.
package httpx

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	// DefaultTimeout is the HTTP client timeout used when the caller does
	// not supply one.
	DefaultTimeout = 30 * time.Second
	// DefaultMaxRetries is the default number of retries after the initial
	// attempt fails transiently.
	DefaultMaxRetries = 4
	// MaxBackoff caps the exponential backoff between retries.
	MaxBackoff = 2 * time.Second
	// maxRetryDrain bounds how much of a transient-failure response body is
	// drained before a retry; beyond the cap the connection is closed rather
	// than reused, which is acceptable for retryable statuses.
	maxRetryDrain = 1 << 20 // 1 MiB
)

// Client is a rate-limiting, retrying HTTP client.
type Client struct {
	HTTP *http.Client
	// MinInterval is the minimum spacing between requests (rate limiting).
	MinInterval time.Duration
	// MaxRetries bounds transient retries (0 means no retries).
	MaxRetries int

	mu   sync.Mutex
	last time.Time
}

// New returns a Client. A nil httpClient gets a default one.
func New(httpClient *http.Client, minInterval time.Duration, maxRetries int) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultTimeout}
	}
	if maxRetries < 0 {
		maxRetries = 0
	}
	return &Client{
		HTTP:        httpClient,
		MinInterval: minInterval,
		MaxRetries:  maxRetries,
	}
}

// Do executes the request built by newRequest with rate limiting and
// bounded retries. newRequest is called once per attempt, so request
// bodies and contexts start fresh; it must not retain state between calls.
//
// The returned *http.Response has an open body that the caller must close.
// Returns a non-nil error (after exhausting retries) for transient failures;
// callers must not treat a 4xx/5xx response as a network error.
func (c *Client) Do(ctx context.Context, newRequest func() (*http.Request, error)) (*http.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	backoff := 250 * time.Millisecond

	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := c.wait(ctx); err != nil {
			return nil, err
		}

		req, err := newRequest()
		if err != nil {
			return nil, err
		}
		req = req.WithContext(ctx)

		resp, err := c.HTTP.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if attempt >= c.MaxRetries {
				return nil, fmt.Errorf("http request failed after %d attempt(s): %w", attempt+1, err)
			}
			if err := sleep(ctx, backoff); err != nil {
				return nil, err
			}
			backoff = nextBackoff(backoff)
			continue
		}

		if isTransient(resp.StatusCode) {
			retryAfter := retryAfter(resp)
			io.Copy(io.Discard, io.LimitReader(resp.Body, maxRetryDrain))
			resp.Body.Close()
			if attempt >= c.MaxRetries {
				return nil, fmt.Errorf("HTTP %s after %d attempt(s)", resp.Status, attempt+1)
			}
			wait := retryAfter
			if wait < backoff {
				wait = backoff
			}
			if err := sleep(ctx, wait); err != nil {
				return nil, err
			}
			backoff = nextBackoff(backoff)
			continue
		}
		return resp, nil
	}
}

func isTransient(status int) bool {
	return status == http.StatusTooManyRequests || (status >= 500 && status < 600)
}

func retryAfter(resp *http.Response) time.Duration {
	if resp == nil {
		return 0
	}
	val := resp.Header.Get("Retry-After")
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	return 0
}

func nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > MaxBackoff {
		d = MaxBackoff
	}
	return d
}

func (c *Client) wait(ctx context.Context) error {
	if c.MinInterval <= 0 {
		return nil
	}
	c.mu.Lock()
	if !c.last.IsZero() {
		elapsed := time.Since(c.last)
		if elapsed < c.MinInterval {
			wait := c.MinInterval - elapsed
			c.last = c.last.Add(c.MinInterval)
			c.mu.Unlock()
			return sleep(ctx, wait)
		}
	}
	c.last = time.Now()
	c.mu.Unlock()
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
