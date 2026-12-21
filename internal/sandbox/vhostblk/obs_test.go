package vhostblk

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestDriverStatsProviderAndVirtQueueMetrics(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	drv := NewDriver(WithLogger(logger), WithSlowBlockThreshold(time.Nanosecond))
	sp, ok := drv.(StatsProvider)
	if !ok {
		t.Fatalf("NewDriver does not implement StatsProvider")
	}
	initial := sp.Stats()
	if initial.ReadOps != 0 || initial.WriteOps != 0 || initial.Inflight != 0 {
		t.Fatalf("unexpected initial stats: %+v", initial)
	}

	backend := newMemBlockBackend(64*1024, 512, false, "obs-disk")
	var stats driverStats
	q := newVirtQueue(2, backend, NewMemoryTable(), 64)
	q.stats = &stats
	q.logger = logger
	q.slowThreshold = time.Nanosecond

	writeBuf := bytes.Repeat([]byte{0xab}, 4096)
	status := []byte{0xff}
	q.executeRequest(&parsedBlkReq{
		head:       1,
		header:     virtioBlkReqHeader{reqType: VirtioBlkTOut, sector: 0},
		readChunks: [][]byte{writeBuf},
		statusByte: status,
	})
	if status[0] != VirtioBlkSOK {
		t.Fatalf("write status = %d, want OK", status[0])
	}

	readBuf := make([]byte, 4096)
	status[0] = 0xff
	q.executeRequest(&parsedBlkReq{
		head:        2,
		header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: 0},
		writeChunks: [][]byte{readBuf},
		statusByte:  status,
	})
	if status[0] != VirtioBlkSOK {
		t.Fatalf("read status = %d, want OK", status[0])
	}

	status[0] = 0xff
	q.executeRequest(&parsedBlkReq{
		head:        3,
		header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: 999999},
		writeChunks: [][]byte{readBuf},
		statusByte:  status,
	})
	if status[0] != VirtioBlkSIOErr {
		t.Fatalf("oob read status = %d, want IOErr", status[0])
	}

	status[0] = 0xff
	q.executeRequest(&parsedBlkReq{
		head:       4,
		header:     virtioBlkReqHeader{reqType: VirtioBlkTFlush},
		statusByte: status,
	})
	if status[0] != VirtioBlkSOK {
		t.Fatalf("flush status = %d, want OK", status[0])
	}

	var discardPayload [VirtioBlkDiscardSegSize]byte
	binary.LittleEndian.PutUint64(discardPayload[0:8], 0)
	binary.LittleEndian.PutUint32(discardPayload[8:12], 8)
	binary.LittleEndian.PutUint32(discardPayload[12:16], 0)
	status[0] = 0xff
	q.executeRequest(&parsedBlkReq{
		head:       5,
		header:     virtioBlkReqHeader{reqType: VirtioBlkTDiscard},
		readChunks: [][]byte{discardPayload[:]},
		statusByte: status,
	})
	if status[0] != VirtioBlkSOK {
		t.Fatalf("discard status = %d, want OK", status[0])
	}

	snap := stats.snapshot()
	if snap.WriteOps != 1 || snap.WriteErrors != 0 || snap.WriteBytes != 4096 || snap.WriteDur.Count != 1 {
		t.Fatalf("unexpected write stats: %+v", snap)
	}
	if snap.ReadOps != 2 || snap.ReadErrors != 1 || snap.ReadBytes != 4096 || snap.ReadDur.Count != 2 {
		t.Fatalf("unexpected read stats: %+v", snap)
	}
	if snap.FlushOps != 1 || snap.FlushErrors != 0 || snap.FlushDur.Count != 1 {
		t.Fatalf("unexpected flush stats: %+v", snap)
	}
	if snap.DiscardOps != 1 || snap.DiscardErrors != 0 {
		t.Fatalf("unexpected discard stats: %+v", snap)
	}
	if snap.Inflight != 0 {
		t.Fatalf("inflight = %d, want 0", snap.Inflight)
	}

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) == 0 {
		t.Fatalf("expected slow_io warning logs")
	}
	foundSlow := false
	for _, line := range lines {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("invalid json log %q: %v", line, err)
		}
		if rec["msg"] == "vhostblk.slow_io" && rec["level"] == "WARN" {
			foundSlow = true
			if _, ok := rec["op"]; !ok {
				t.Fatalf("missing op in slow_io log: %v", rec)
			}
			if _, ok := rec["duration_ms"]; !ok {
				t.Fatalf("missing duration_ms in slow_io log: %v", rec)
			}
		}
	}
	if !foundSlow {
		t.Fatalf("expected vhostblk.slow_io WARN log, got %q", logBuf.String())
	}
}
