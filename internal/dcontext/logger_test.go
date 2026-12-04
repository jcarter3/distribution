package dcontext

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
)

func TestParseLevelAndLevelString(t *testing.T) {
	tests := []struct {
		input string
		level slog.Level
		want  string
	}{
		{"trace", LevelTrace, "trace"},
		{"debug", slog.LevelDebug, "debug"},
		{"info", slog.LevelInfo, "info"},
		{"warn", slog.LevelWarn, "warning"},
		{"warning", slog.LevelWarn, "warning"},
		{"error", slog.LevelError, "error"},
		{"fatal", LevelFatal, "fatal"},
		{"panic", LevelPanic, "panic"},
	}

	for _, tc := range tests {
		lvl, err := ParseLevel(tc.input)
		if err != nil {
			t.Fatalf("ParseLevel(%q) unexpected error: %v", tc.input, err)
		}
		if lvl != tc.level {
			t.Errorf("ParseLevel(%q) = %v, want %v", tc.input, lvl, tc.level)
		}
		if got := LevelString(lvl); got != tc.want {
			t.Errorf("LevelString(%v) = %q, want %q", lvl, got, tc.want)
		}
	}

	if _, err := ParseLevel("invalid"); err == nil {
		t.Error("expected error for invalid level")
	}
}

func TestNewLogHandlerFormats(t *testing.T) {
	prevHandler := DefaultHandler()
	t.Cleanup(func() {
		SetDefaultHandler(prevHandler)
	})

	t.Run("json with caller and context", func(t *testing.T) {
		var buf bytes.Buffer
		h, err := NewLogHandler(&buf, LogHandlerOptions{
			Level:        slog.LevelDebug,
			Formatter:    "json",
			ReportCaller: true,
			Fields:       map[string]any{"service": "registry"},
		})
		if err != nil {
			t.Fatal(err)
		}
		SetDefaultHandler(h)

		req, _ := http.NewRequest(http.MethodGet, "http://example.com/v2/", nil)
		ctx := WithRequest(context.Background(), req)
		slog.WarnContext(ctx, "hello <world>", "error", errors.New("boom"), "k", "v")

		// Verify HTML characters are not escaped.
		if !strings.Contains(buf.String(), "hello <world>") {
			t.Fatalf("expected unescaped HTML in JSON output, got %s", buf.String())
		}

		var got map[string]any
		if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got["level"] != "warning" {
			t.Errorf("level = %v, want warning", got["level"])
		}
		if got["msg"] != "hello <world>" {
			t.Errorf("msg = %v, want hello <world>", got["msg"])
		}
		if got["error"] != "boom" {
			t.Errorf("error = %v, want boom", got["error"])
		}
		if got["k"] != "v" {
			t.Errorf("k = %v, want v", got["k"])
		}
		if got["service"] != "registry" {
			t.Errorf("service = %v, want registry", got["service"])
		}
		if got["http.request.method"] != http.MethodGet {
			t.Errorf("http.request.method = %v, want GET", got["http.request.method"])
		}
		if _, ok := got["http.request.id"]; !ok {
			t.Error("expected http.request.id field")
		}
		if _, ok := got["func"]; !ok {
			t.Error("expected func field")
		}
		if _, ok := got["file"]; !ok {
			t.Error("expected file field")
		}
	})

	t.Run("text", func(t *testing.T) {
		var buf bytes.Buffer
		h, err := NewLogHandler(&buf, LogHandlerOptions{
			Level:     slog.LevelInfo,
			Formatter: "text",
		})
		if err != nil {
			t.Fatal(err)
		}
		SetDefaultHandler(h)

		slog.Info("plain text")
		out := buf.String()
		if !strings.Contains(out, "level=info") || !strings.Contains(out, `msg="plain text"`) {
			t.Fatalf("unexpected text output: %s", out)
		}
	})
}

func TestContextHandlerSkipsLookupsWhenDisabled(t *testing.T) {
	prevHandler := DefaultHandler()
	t.Cleanup(func() { SetDefaultHandler(prevHandler) })

	h, err := NewLogHandler(io.Discard, LogHandlerOptions{
		Level:     slog.LevelError,
		Formatter: "text",
	})
	if err != nil {
		t.Fatal(err)
	}
	SetDefaultHandler(h)

	req, _ := http.NewRequest(http.MethodGet, "http://example.com/v2/", nil)
	reqCtx := WithRequest(context.Background(), req)

	// Info and Debug are disabled at Error level; request ID should not even be generated.
	slog.DebugContext(reqCtx, "skipped")
	slog.InfoContext(reqCtx, "skipped", "count", 123)

	if hrc := reqCtx.(*httpRequestContext); hrc.id != "" {
		t.Errorf("expected request ID to remain ungenerated when logging is disabled, got %q", hrc.id)
	}
}
