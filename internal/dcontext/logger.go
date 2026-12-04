package dcontext

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/distribution/distribution/v3/internal/requestutil"
)

// Custom slog levels matching logrus Trace, Fatal, and Panic levels.
const (
	LevelTrace = slog.Level(-8)
	LevelFatal = slog.Level(12)
	LevelPanic = slog.Level(16)
)

// ParseLevel parses a logrus-compatible level name into an slog.Level.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "trace":
		return LevelTrace, nil
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	case "fatal":
		return LevelFatal, nil
	case "panic":
		return LevelPanic, nil
	default:
		return slog.LevelInfo, fmt.Errorf("not a valid log level: %q", s)
	}
}

// LevelString formats an slog.Level using logrus-compatible lowercase names.
func LevelString(l slog.Level) string {
	switch {
	case l <= LevelTrace:
		return "trace"
	case l < slog.LevelInfo:
		return "debug"
	case l < slog.LevelWarn:
		return "info"
	case l < slog.LevelError:
		return "warning"
	case l < LevelFatal:
		return "error"
	case l < LevelPanic:
		return "fatal"
	default:
		return "panic"
	}
}

// LogHandlerOptions configures a logrus-compatible slog.Handler.
type LogHandlerOptions struct {
	Level        slog.Leveler
	Formatter    string // "text", "json", or "logstash"
	ReportCaller bool
	Fields       map[string]any // static fields included on every log record
}

// NewLogHandler constructs an slog.Handler matching distribution's configured
// log format ("text", "json", or "logstash") with lowercase level names,
// RFC3339Nano timestamps, static fields, optional caller reporting, and lazy
// context attribute extraction.
func NewLogHandler(w io.Writer, opts LogHandlerOptions) (slog.Handler, error) {
	if w == nil {
		w = os.Stderr
	}
	level := opts.Level
	if level == nil {
		level = slog.LevelInfo
	}

	hOpts := &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.LevelKey {
				if lvl, ok := a.Value.Any().(slog.Level); ok {
					a.Value = slog.StringValue(LevelString(lvl))
				}
			}
			return a
		},
	}

	var (
		base    slog.Handler
		funcKey = "func"
	)
	switch opts.Formatter {
	case "", "text":
		base = slog.NewTextHandler(w, hOpts)
	case "json":
		base = slog.NewJSONHandler(w, hOpts)
	case "logstash":
		base = slog.NewJSONHandler(w, hOpts)
		funcKey = "function"
	default:
		return nil, fmt.Errorf("unsupported logging formatter: %q", opts.Formatter)
	}

	staticAttrs := make([]slog.Attr, 0, 1+len(opts.Fields))
	staticAttrs = append(staticAttrs, slog.String("go.version", runtime.Version()))
	for k, v := range opts.Fields {
		staticAttrs = append(staticAttrs, slog.Any(k, v))
	}
	base = base.WithAttrs(staticAttrs)

	if opts.ReportCaller {
		base = &callerHandler{Handler: base, funcKey: funcKey}
	}
	return base, nil
}

// enrichRecordFromContext attaches request, route, auth, version, and instance
// attributes from ctx onto r. Called lazily only when a record is actually
// being handled (i.e. after Enabled returned true).
func enrichRecordFromContext(ctx context.Context, r slog.Record) slog.Record {
	if ctx == nil {
		return r
	}
	var attrs [16]slog.Attr
	n := 0
	add := func(a slog.Attr) {
		if n < len(attrs) {
			attrs[n] = a
			n++
		}
	}

	if v := ctx.Value("instance.id"); v != nil {
		add(slog.Any("instance.id", v))
	}
	if v := ctx.Value(versionKey{}); v != nil {
		add(slog.Any("version", v))
	}
	if hrc, ok := ctx.Value(httpRequestContextKey{}).(*httpRequestContext); ok && hrc != nil {
		add(slog.String("http.request.id", hrc.requestID()))
		add(slog.String("http.request.method", hrc.r.Method))
		add(slog.String("http.request.host", hrc.r.Host))
		add(slog.String("http.request.uri", hrc.r.RequestURI))
		if ref := hrc.r.Referer(); ref != "" {
			add(slog.String("http.request.referer", ref))
		}
		add(slog.String("http.request.useragent", hrc.r.UserAgent()))
		add(slog.String("http.request.remoteaddr", requestutil.RemoteAddr(hrc.r)))
		if ct := hrc.r.Header.Get("Content-Type"); ct != "" {
			add(slog.String("http.request.contenttype", ct))
		}
	}
	for _, k := range contextAttrKeys {
		if v := ctx.Value(k); v != nil {
			add(slog.Any(k, v))
		}
	}

	if n > 0 {
		r = r.Clone()
		r.AddAttrs(attrs[:n]...)
	}
	return r
}

var contextAttrKeys = [...]string{
	"vars.name",
	"vars.reference",
	"vars.digest",
	"vars.uuid",
	"auth.user.name",
}

// callerHandler adds logrus-compatible "func" (or "function") and "file"
// attributes from the record's PC when ReportCaller is enabled.
type callerHandler struct {
	slog.Handler
	funcKey string
}

func (h *callerHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.PC != 0 {
		fs := runtime.CallersFrames([]uintptr{r.PC})
		f, _ := fs.Next()
		if f.Function != "" || f.File != "" {
			r = r.Clone()
			r.AddAttrs(
				slog.String(h.funcKey, f.Function),
				slog.String("file", fmt.Sprintf("%s:%d", f.File, f.Line)),
			)
		}
	}
	return h.Handler.Handle(ctx, r)
}

func (h *callerHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &callerHandler{Handler: h.Handler.WithAttrs(attrs), funcKey: h.funcKey}
}

func (h *callerHandler) WithGroup(name string) slog.Handler {
	return &callerHandler{Handler: h.Handler.WithGroup(name), funcKey: h.funcKey}
}

// rootHandler delegates to an atomically swappable slog.Handler so
// configuration, hooks, and tests can update the handler without rebuilding
// existing loggers.
type rootHandler struct {
	ptr atomic.Pointer[slog.Handler]
}

func (rh *rootHandler) current() slog.Handler {
	return *rh.ptr.Load()
}

func (rh *rootHandler) set(h slog.Handler) {
	rh.ptr.Store(&h)
}

func (rh *rootHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return rh.current().Enabled(ctx, level)
}

func (rh *rootHandler) Handle(ctx context.Context, r slog.Record) error {
	return rh.current().Handle(ctx, enrichRecordFromContext(ctx, r))
}

func (rh *rootHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &attrProxyHandler{root: rh, attrs: attrs}
}

func (rh *rootHandler) WithGroup(name string) slog.Handler {
	return rh.current().WithGroup(name)
}

type attrProxyHandler struct {
	root  *rootHandler
	attrs []slog.Attr
}

func (h *attrProxyHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.root.current().Enabled(ctx, level)
}

func (h *attrProxyHandler) Handle(ctx context.Context, r slog.Record) error {
	return h.root.current().WithAttrs(h.attrs).Handle(ctx, enrichRecordFromContext(ctx, r))
}

func (h *attrProxyHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	combined := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	combined = append(combined, h.attrs...)
	combined = append(combined, attrs...)
	return &attrProxyHandler{root: h.root, attrs: combined}
}

func (h *attrProxyHandler) WithGroup(name string) slog.Handler {
	return h.root.current().WithAttrs(h.attrs).WithGroup(name)
}

var globalRoot rootHandler

func init() {
	h, _ := NewLogHandler(os.Stderr, LogHandlerOptions{
		Level:     slog.LevelInfo,
		Formatter: "text",
	})
	globalRoot.set(h)
	slog.SetDefault(slog.New(&globalRoot))
}

// SetDefaultHandler replaces the underlying slog.Handler used by slog.Default().
// It returns the previous handler.
func SetDefaultHandler(h slog.Handler) slog.Handler {
	prev := globalRoot.current()
	globalRoot.set(h)
	slog.SetDefault(slog.New(&globalRoot))
	return prev
}

// DefaultHandler returns the current underlying slog.Handler.
func DefaultHandler() slog.Handler {
	return globalRoot.current()
}
