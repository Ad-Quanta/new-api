package telemetry

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInitIsDisabledByDefault(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "false")
	t.Setenv("OTEL_INSTRUMENTATION_GENAI_ENABLED", "false")

	previous := provider.Swap(nil)
	t.Cleanup(func() {
		provider.Store(previous)
	})

	require.NoError(t, Init())
	assert.Nil(t, tracerProvider())
}
