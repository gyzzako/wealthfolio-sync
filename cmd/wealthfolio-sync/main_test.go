package main

import (
	"net/http"
	"testing"
)

func TestNewHTTPServerHasTimeouts(t *testing.T) {
	// Every API handler is fast JSON (health/ready/status; /sync returns
	// 202 immediately), so conservative timeouts cost nothing and bound
	// slow-client and hung-response abuse.
	srv := newHTTPServer(":0", http.NotFoundHandler())
	if srv.Addr != ":0" {
		t.Errorf("Addr = %q, want :0", srv.Addr)
	}
	if srv.Handler == nil {
		t.Error("Handler must be set")
	}
	if srv.ReadHeaderTimeout != readHeaderTimeout {
		t.Errorf("ReadHeaderTimeout = %v, want %v", srv.ReadHeaderTimeout, readHeaderTimeout)
	}
	if srv.ReadTimeout != readTimeout {
		t.Errorf("ReadTimeout = %v, want %v", srv.ReadTimeout, readTimeout)
	}
	if srv.WriteTimeout != writeTimeout {
		t.Errorf("WriteTimeout = %v, want %v", srv.WriteTimeout, writeTimeout)
	}
	if srv.IdleTimeout != idleTimeout {
		t.Errorf("IdleTimeout = %v, want %v", srv.IdleTimeout, idleTimeout)
	}
}
