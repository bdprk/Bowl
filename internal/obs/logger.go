package obs

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
)

func DiscardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func ParseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("obs: invalid log level %q (expected debug, info, warn, or error)", raw)
	}
}

func NormalizeLogFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "json":
		return "json", nil
	case "text":
		return "text", nil
	default:
		return "", fmt.Errorf("obs: invalid log format %q (expected json or text)", raw)
	}
}

func NewLogger(w io.Writer, levelRaw, formatRaw string) (*slog.Logger, error) {
	if w == nil {
		return DiscardLogger(), nil
	}
	level, err := ParseLogLevel(levelRaw)
	if err != nil {
		return nil, err
	}
	format, err := NormalizeLogFormat(formatRaw)
	if err != nil {
		return nil, err
	}
	opts := &slog.HandlerOptions{
		Level: level,
	}
	var base slog.Handler
	if format == "text" {
		base = slog.NewTextHandler(w, opts)
	} else {
		base = slog.NewJSONHandler(w, opts)
	}
	return slog.New(&traceHandler{base: base}), nil
}

type traceHandler struct {
	base slog.Handler
}

func (h *traceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func (h *traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if id := TraceIDFromContext(ctx); id != "" {
		hasTrace := false
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "trace_id" {
				hasTrace = true
				return false
			}
			return true
		})
		if !hasTrace {
			cloned := r.Clone()
			cloned.AddAttrs(slog.String("trace_id", id))
			return h.base.Handle(ctx, cloned)
		}
	}
	return h.base.Handle(ctx, r)
}

func (h *traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceHandler{base: h.base.WithAttrs(attrs)}
}

func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{base: h.base.WithGroup(name)}
}
