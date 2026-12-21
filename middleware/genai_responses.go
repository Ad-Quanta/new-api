package middleware

import (
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/telemetry"

	"github.com/gin-gonic/gin"
)

type codexInteractionWriter struct {
	gin.ResponseWriter
	context *gin.Context
}

func (w *codexInteractionWriter) Write(data []byte) (int, error) {
	written, err := w.ResponseWriter.Write(data)
	if written > 0 {
		telemetry.ObserveClientResponse(w.context, data[:written], w.isStream())
	}
	return written, err
}

func (w *codexInteractionWriter) WriteString(data string) (int, error) {
	written, err := w.ResponseWriter.WriteString(data)
	if written > 0 {
		telemetry.ObserveClientResponse(w.context, []byte(data[:written]), w.isStream())
	}
	return written, err
}

func (w *codexInteractionWriter) isStream() bool {
	return strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "text/event-stream")
}

func GenAIResponsesTelemetry() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !telemetry.Enabled() || !isGenAIResponsesPath(c.Request) {
			c.Next()
			return
		}

		telemetry.BeginGenAIResponses(c)
		writer := &codexInteractionWriter{ResponseWriter: c.Writer, context: c}
		c.Writer = writer
		defer func() {
			telemetry.FinishGenAIResponses(c, writer.Status())
		}()
		c.Next()
	}
}

func isGenAIResponsesPath(request *http.Request) bool {
	if request == nil || request.Method != http.MethodPost || request.URL == nil {
		return false
	}
	return request.URL.Path == "/v1/responses" || request.URL.Path == "/v1/responses/compact"
}
