package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIsCodexInteractionPath(t *testing.T) {
	tests := []struct {
		method string
		path   string
		want   bool
	}{
		{method: http.MethodPost, path: "/v1/responses", want: true},
		{method: http.MethodPost, path: "/v1/responses/compact", want: true},
		{method: http.MethodGet, path: "/v1/responses", want: false},
		{method: http.MethodPost, path: "/v1/chat/completions", want: false},
	}
	for _, test := range tests {
		request := httptest.NewRequest(test.method, test.path, nil)
		if got := isCodexInteractionPath(request); got != test.want {
			t.Fatalf("%s %s: got %t, want %t", test.method, test.path, got, test.want)
		}
	}
}
