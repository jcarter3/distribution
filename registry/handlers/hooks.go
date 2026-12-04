package handlers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/distribution/distribution/v3/internal/dcontext"
)

// mailHookHandler wraps an slog.Handler and emails log records matching any of
// the configured levels.
type mailHookHandler struct {
	slog.Handler
	levels map[slog.Level]struct{}
	mail   *mailer
	attrs  []slog.Attr
}

func newMailHookHandler(next slog.Handler, levelNames []string, m *mailer) *mailHookHandler {
	levels := make(map[slog.Level]struct{}, len(levelNames))
	for _, v := range levelNames {
		lv, err := dcontext.ParseLevel(v)
		if err == nil {
			levels[lv] = struct{}{}
		}
	}
	return &mailHookHandler{
		Handler: next,
		levels:  levels,
		mail:    m,
	}
}

func (h *mailHookHandler) Handle(ctx context.Context, r slog.Record) error {
	if _, ok := h.levels[r.Level]; ok {
		_ = h.send(r)
	}
	return h.Handler.Handle(ctx, r)
}

func (h *mailHookHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	combined := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	combined = append(combined, h.attrs...)
	combined = append(combined, attrs...)
	return &mailHookHandler{
		Handler: h.Handler.WithAttrs(attrs),
		levels:  h.levels,
		mail:    h.mail,
		attrs:   combined,
	}
}

func (h *mailHookHandler) WithGroup(name string) slog.Handler {
	return &mailHookHandler{
		Handler: h.Handler.WithGroup(name),
		levels:  h.levels,
		mail:    h.mail,
		attrs:   h.attrs,
	}
}

func (h *mailHookHandler) send(r slog.Record) error {
	host, _, ok := strings.Cut(h.mail.Addr, ":")
	if !ok || host == "" {
		return errors.New("invalid Mail Address")
	}
	subject := fmt.Sprintf("[%s] %s: %s", dcontext.LevelString(r.Level), host, r.Message)

	var sb strings.Builder
	sb.WriteString("\n\t")
	sb.WriteString(r.Message)
	sb.WriteString("\n")

	for _, a := range h.attrs {
		fmt.Fprintf(&sb, "\t%s: %v\n", a.Key, a.Value.Any())
	}
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&sb, "\t%s: %v\n", a.Key, a.Value.Any())
		return true
	})
	sb.WriteString("\t")

	return h.mail.sendMail(subject, sb.String())
}
