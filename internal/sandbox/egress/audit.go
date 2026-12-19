package egress

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

const DefaultMaxMemoryAuditEvents = 10_000

type AuditSink interface {
	Record(ctx context.Context, ev AuditEvent) error
}

type MemoryAuditSink struct {
	mu        sync.Mutex
	nextID    int64
	maxEvents int
	events    []AuditEvent
	head      int
	count     int
}

func NewMemoryAuditSink() *MemoryAuditSink {
	return NewMemoryAuditSinkWithLimit(DefaultMaxMemoryAuditEvents)
}

func NewMemoryAuditSinkWithLimit(maxEvents int) *MemoryAuditSink {
	if maxEvents <= 0 {
		maxEvents = DefaultMaxMemoryAuditEvents
	}
	return &MemoryAuditSink{
		maxEvents: maxEvents,
	}
}

func (m *MemoryAuditSink) Record(_ context.Context, ev AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.maxEvents <= 0 {
		m.maxEvents = DefaultMaxMemoryAuditEvents
	}
	m.nextID++
	ev.ID = m.nextID
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	if len(ev.SecretIDs) > 0 {
		copied := make([]SecretID, len(ev.SecretIDs))
		copy(copied, ev.SecretIDs)
		ev.SecretIDs = copied
	}
	if len(m.events) < m.maxEvents {
		m.events = append(m.events, ev)
		m.count = len(m.events)
		return nil
	}
	m.events[m.head] = ev
	m.head = (m.head + 1) % m.maxEvents
	m.count = m.maxEvents
	return nil
}

func (m *MemoryAuditSink) Events() []AuditEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.count == 0 {
		return []AuditEvent{}
	}
	out := make([]AuditEvent, m.count)
	for i := 0; i < m.count; i++ {
		out[i] = m.events[(m.head+i)%len(m.events)]
	}
	return out
}

func (m *MemoryAuditSink) List(filter AuditFilter) []AuditEvent {
	m.mu.Lock()
	defer m.mu.Unlock()

	filtered := make([]AuditEvent, 0, m.count)
	for i := m.count - 1; i >= 0; i-- {
		ev := m.events[(m.head+i)%len(m.events)]
		if filter.SandboxID != "" && ev.SandboxID != filter.SandboxID {
			continue
		}
		if filter.Decision != "" && ev.Decision != filter.Decision {
			continue
		}
		filtered = append(filtered, ev)
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	if offset >= len(filtered) {
		return []AuditEvent{}
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultAuditLimit
	}
	end := offset + limit
	if end > len(filtered) {
		end = len(filtered)
	}
	return filtered[offset:end]
}

func (m *MemoryAuditSink) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = nil
	m.head = 0
	m.count = 0
}

func (s *pgStore) Record(ctx context.Context, ev AuditEvent) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = s.now().UTC()
	}
	decision := ev.Decision
	if decision != ActionAllow && decision != ActionDeny {
		decision = ActionDeny
	}
	secretIDs := make([]string, len(ev.SecretIDs))
	for i, id := range ev.SecretIDs {
		secretIDs[i] = string(id)
	}
	_, err := s.queries.InsertAuditEvent(ctx, sqlcgen.InsertAuditEventParams{
		SandboxID:      ev.SandboxID,
		PolicyID:       string(ev.PolicyID),
		Protocol:       ev.Protocol,
		Method:         ev.Method,
		Host:           ev.Host,
		Port:           int32(ev.Port),
		ResolvedIp:     ev.ResolvedIP,
		Path:           ev.Path,
		Decision:       string(decision),
		Reason:         ev.Reason,
		StatusCode:     int32(ev.StatusCode),
		SecretInjected: ev.SecretInjected,
		SecretIds:      secretIDs,
		BytesSent:      max(ev.BytesSent, 0),
		BytesReceived:  max(ev.BytesReceived, 0),
		DurationMs:     max(ev.DurationMs, 0),
		CreatedAtNs:    ev.CreatedAt.UTC().UnixNano(),
	})
	return err
}

func (s *pgStore) ListAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if filter.Decision != "" && filter.Decision != ActionAllow && filter.Decision != ActionDeny {
		return nil, fmt.Errorf("%w: invalid decision filter %q", ErrInvalidInput, filter.Decision)
	}
	if filter.Limit < 0 || filter.Offset < 0 {
		return nil, fmt.Errorf("%w: limit and offset must not be negative", ErrInvalidInput)
	}
	limit := filter.Limit
	if limit == 0 {
		limit = defaultAuditLimit
	}

	var out []AuditEvent
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rows, err := q.ListAuditEvents(ctx, sqlcgen.ListAuditEventsParams{
			SandboxID: filter.SandboxID,
			Decision:  string(filter.Decision),
			RowLimit:  int32(limit),
			RowOffset: int32(filter.Offset),
		})
		if err != nil {
			return err
		}
		out = make([]AuditEvent, len(rows))
		for i, row := range rows {
			out[i] = auditRowToEvent(row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func auditRowToEvent(row sqlcgen.EgressAuditEvent) AuditEvent {
	sids := make([]SecretID, len(row.SecretIds))
	for i, sid := range row.SecretIds {
		sids[i] = SecretID(sid)
	}
	return AuditEvent{
		ID:             row.ID,
		SandboxID:      row.SandboxID,
		PolicyID:       PolicyID(row.PolicyID),
		Protocol:       row.Protocol,
		Method:         row.Method,
		Host:           row.Host,
		Port:           int(row.Port),
		ResolvedIP:     row.ResolvedIp,
		Path:           row.Path,
		Decision:       Action(row.Decision),
		Reason:         row.Reason,
		StatusCode:     int(row.StatusCode),
		SecretInjected: row.SecretInjected,
		SecretIDs:      sids,
		BytesSent:      row.BytesSent,
		BytesReceived:  row.BytesReceived,
		DurationMs:     row.DurationMs,
		CreatedAt:      time.Unix(0, row.CreatedAtNs).UTC(),
	}
}

func RedactAuditEvent(ev AuditEvent, secretValues []string) AuditEvent {
	if ev.Path != "" {
		if idx := strings.IndexByte(ev.Path, '?'); idx >= 0 {
			ev.Path = ev.Path[:idx]
		}
		if u, err := url.Parse(ev.Path); err == nil && u.Path != "" {
			ev.Path = u.Path
		}
	}
	for _, val := range secretValues {
		if val == "" {
			continue
		}
		ev.Path = strings.ReplaceAll(ev.Path, val, "[REDACTED]")
		ev.Reason = strings.ReplaceAll(ev.Reason, val, "[REDACTED]")
		ev.Host = strings.ReplaceAll(ev.Host, val, "[REDACTED]")
	}
	return ev
}
