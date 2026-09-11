package controller

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTraceResponseWriterCapturesTextOnly(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		want        string
	}{
		{name: "json", contentType: "application/json", want: "hello"},
		{name: "event stream", contentType: "text/event-stream", want: "hello"},
		{name: "audio", contentType: "audio/mpeg", want: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			context, _ := gin.CreateTestContext(recorder)
			writer := &traceResponseWriter{ResponseWriter: context.Writer, max: 5}
			writer.Header().Set("Content-Type", test.contentType)

			n, err := writer.Write([]byte("hello world"))
			require.NoError(t, err)
			assert.Equal(t, len("hello world"), n)
			assert.Equal(t, "hello world", recorder.Body.String())
			assert.Equal(t, test.want, writer.body.String())
		})
	}
}
