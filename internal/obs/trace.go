package obs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"
)

const (
	HeaderTraceparent = "traceparent"
	HeaderRequestID   = "X-Request-ID"
)

type traceIDKey struct{}

func WithTraceID(ctx context.Context, traceID string) context.Context {
	if ctx == nil || traceID == "" {
		return ctx
	}
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(traceIDKey{}).(string)
	return v
}

func NewTraceID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	if isAllZero(b[:]) {
		b[15] = 1
	}
	return hex.EncodeToString(b[:])
}

func NewSpanID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	if isAllZero(b[:]) {
		b[7] = 1
	}
	return hex.EncodeToString(b[:])
}

func FormatTraceparent(traceID string) string {
	if !isValidHexID(traceID, 32) {
		traceID = NewTraceID()
	}
	return "00-" + strings.ToLower(traceID) + "-" + NewSpanID() + "-01"
}

func ParseTraceparent(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	parts := strings.Split(trimmed, "-")
	if len(parts) < 4 {
		return "", false
	}
	version := strings.ToLower(parts[0])
	if len(version) != 2 || version == "ff" || !isHexString(version) {
		return "", false
	}
	if version == "00" && len(parts) != 4 {
		return "", false
	}
	traceID := strings.ToLower(parts[1])
	spanID := strings.ToLower(parts[2])
	flags := strings.ToLower(parts[3])
	if !isValidHexID(traceID, 32) || !isValidHexID(spanID, 16) {
		return "", false
	}
	if len(flags) != 2 || !isHexString(flags) {
		return "", false
	}
	return traceID, true
}

func ExtractOrNewTraceID(h http.Header) string {
	if h != nil {
		if id, ok := ParseTraceparent(h.Get(HeaderTraceparent)); ok {
			return id
		}
		if reqID := strings.TrimSpace(h.Get(HeaderRequestID)); isValidHexID(reqID, 32) {
			return strings.ToLower(reqID)
		}
	}
	return NewTraceID()
}

func isValidHexID(s string, expectedLen int) bool {
	if len(s) != expectedLen {
		return false
	}
	nonZero := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !isHexChar(c) {
			return false
		}
		if c != '0' {
			nonZero = true
		}
	}
	return nonZero
}

func isHexString(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isHexChar(s[i]) {
			return false
		}
	}
	return len(s) > 0
}

func isHexChar(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
