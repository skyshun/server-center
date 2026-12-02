package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSPAHandlerServesRootAndClientRoutes(t *testing.T) {
	h := SPAHandler()

	for _, p := range []string{"/", "/nodes", "/queues"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, p, nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: expected 200, got %d", p, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "Server Center") {
			t.Fatalf("GET %s: expected body to contain 'Server Center'", p)
		}
	}
}
