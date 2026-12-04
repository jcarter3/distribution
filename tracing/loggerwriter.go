package tracing

import (
	"context"
	"log/slog"
)

// loggerWriter is a custom writer that implements the io.Writer interface.
// It is designed to redirect log messages to slog, specifically
// for use with OpenTelemetry's stdouttrace exporter.
type loggerWriter struct {
	ctx context.Context
}

// Write logs the data using the Debug level.
func (lw *loggerWriter) Write(p []byte) (n int, err error) {
	slog.DebugContext(lw.ctx, string(p))
	return len(p), nil
}

// Handle logs the error using the Error level.
func (lw *loggerWriter) Handle(err error) {
	slog.ErrorContext(lw.ctx, "otel error", "error", err)
}
