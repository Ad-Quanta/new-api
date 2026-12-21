package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGenAIResponsesPath(t *testing.T) {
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
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.path, nil)
			assert.Equal(t, test.want, isGenAIResponsesPath(request))
		})
	}
}
