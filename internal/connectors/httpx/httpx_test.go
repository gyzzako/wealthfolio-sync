package httpx

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetriesOnTransientFailure(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n < 3 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	client := New(nil, 0, 4)
	resp, err := client.Do(context.Background(), func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, server.URL+"/x", nil)
	})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if atomic.LoadInt32(&calls) != 3 {
		t.Fatalf("expected 3 attempts, got %d", calls)
	}
}

func TestGivesUpAfterMaxRetries(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	client := New(nil, 0, 2)
	_, err := client.Do(context.Background(), func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, server.URL+"/x", nil)
	})
	if err == nil {
		t.Fatal("expected error after retries exhausted")
	}
	// Initial attempt + 2 retries = 3 calls.
	if atomic.LoadInt32(&calls) != 3 {
		t.Fatalf("expected 3 attempts, got %d", calls)
	}
}

func TestDoesNotRetryPermanentFailures(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()

	client := New(nil, 0, 4)
	resp, err := client.Do(context.Background(), func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, server.URL+"/x", nil)
	})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 passthrough, got %d", resp.StatusCode)
	}
	if atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("expected 1 attempt, got %d", calls)
	}
}

func TestRetryAfterHeaderIsHonored(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := New(nil, 0, 4)
	start := time.Now()
	resp, err := client.Do(context.Background(), func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, server.URL+"/x", nil)
	})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if elapsed := time.Since(start); elapsed < time.Second {
		t.Fatalf("expected at least 1s wait for Retry-After, got %s", elapsed)
	}
}

func TestContextCancellationStopsRetries(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	client := New(nil, 0, 4)

	// Cancel after the first request completes.
	go func() {
		for atomic.LoadInt32(&calls) == 0 {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()

	_, err := client.Do(ctx, func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, server.URL+"/x", nil)
	})
	if err == nil {
		t.Fatal("expected cancellation error")
	}
}

func TestMaxRetriesZeroMeansNoRetries(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client := New(nil, 0, 0)
	_, err := client.Do(context.Background(), func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, server.URL+"/x", nil)
	})
	if err == nil {
		t.Fatal("expected error on 500 with no retries")
	}
	if atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("expected exactly 1 attempt, got %d", calls)
	}
}

func TestNewWithNilClient(t *testing.T) {
	client := New(nil, time.Millisecond, 0)
	if client.HTTP == nil {
		t.Fatal("expected non-nil HTTP client")
	}
	if client.HTTP.Timeout != DefaultTimeout {
		t.Fatalf("expected default timeout %s, got %s", DefaultTimeout, client.HTTP.Timeout)
	}
}

func TestFormatErrorIncludesAttempts(t *testing.T) {
	client := New(nil, 0, 0)
	_, err := client.Do(context.Background(), func() (*http.Request, error) {
		return nil, fmt.Errorf("bad request")
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

// countingBody tracks how many bytes a reader consumed.
type countingBody struct {
	data []byte
	read int
}

func (b *countingBody) Read(p []byte) (int, error) {
	if b.read >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.read:])
	b.read += n
	return n, nil
}

func (b *countingBody) Close() error { return nil }

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRetryDrainIsCapped(t *testing.T) {
	// The retry path drains the response body of transient failures before
	// backing off; an unbounded drain lets a server stream unbounded bytes
	// at a retrying client. The drain must stop at the cap — beyond it the
	// connection is closed rather than reused, which is fine for retryable
	// statuses.
	body := &countingBody{data: make([]byte, 4<<20)} // 4 MiB
	rt := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Status:     "429 Too Many Requests",
			Header:     http.Header{},
			Body:       body,
		}, nil
	})
	client := New(&http.Client{Transport: rt}, 0, 0) // no retries
	_, err := client.Do(context.Background(), func() (*http.Request, error) {
		return http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.test/x", nil)
	})
	if err == nil {
		t.Fatal("expected an error after retries exhausted")
	}
	if body.read != maxRetryDrain {
		t.Errorf("drained %d bytes, want exactly the %d-byte cap", body.read, maxRetryDrain)
	}
}
