package vhostblk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	maxIndirectDescs       = 1024
	maxBatchConcurrency    = 64
	maxGlobalIOWorkers     = 1024
	maxDiscardPayloadBytes = 128 * VirtioBlkDiscardSegSize
	coalesceBufSize        = 1 << 20
	coalesceBufAlign       = 4096
)

type alignedIOBuf struct {
	raw []byte
	buf []byte
}

var coalesceBufPool = sync.Pool{
	New: func() any {
		raw := make([]byte, coalesceBufSize+coalesceBufAlign)
		addr := uintptr(unsafe.Pointer(&raw[0]))
		pad := int((coalesceBufAlign - (addr % coalesceBufAlign)) % coalesceBufAlign)
		return &alignedIOBuf{
			raw: raw,
			buf: raw[pad : pad+coalesceBufSize],
		}
	},
}

func getCoalesceBuf() *alignedIOBuf {
	return coalesceBufPool.Get().(*alignedIOBuf)
}

func putCoalesceBuf(b *alignedIOBuf) {
	if b != nil {
		coalesceBufPool.Put(b)
	}
}

type tokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newTokenBucket(ratePerSec int64, minBurst int64) *tokenBucket {
	if ratePerSec <= 0 {
		return nil
	}
	burst := float64(ratePerSec)
	if float64(minBurst) > burst {
		burst = float64(minBurst)
	}
	return &tokenBucket{
		rate:   float64(ratePerSec),
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (b *tokenBucket) reserve(n int64) time.Duration {
	if b == nil || n <= 0 {
		return 0
	}
	b.mu.Lock()
	now := time.Now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.last = now
	}
	b.tokens -= float64(n)
	var wait time.Duration
	if b.tokens < 0 {
		wait = time.Duration((-b.tokens / b.rate) * float64(time.Second))
	}
	b.mu.Unlock()
	return wait
}

type ioRateLimiter struct {
	iops  *tokenBucket
	bytes *tokenBucket
}

func newIORateLimiter(iopsPerSec, bytesPerSec int64) *ioRateLimiter {
	if iopsPerSec <= 0 && bytesPerSec <= 0 {
		return nil
	}
	return &ioRateLimiter{
		iops:  newTokenBucket(iopsPerSec, 1),
		bytes: newTokenBucket(bytesPerSec, VirtioBlkSectorSize),
	}
}

func (l *ioRateLimiter) wait(ops, bytes int64, stopCh <-chan struct{}) bool {
	if l == nil {
		return true
	}
	w1 := l.iops.reserve(ops)
	w2 := l.bytes.reserve(bytes)
	wait := w1
	if w2 > wait {
		wait = w2
	}
	if wait <= 0 {
		return true
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-stopCh:
		return false
	}
}

type virtQueue struct {
	index         uint32
	backend       BlockBackend
	mem           *MemoryTable
	maxQueueSize  uint16
	limiter       *ioRateLimiter
	ioSem         chan struct{}
	stats         *driverStats
	logger        *slog.Logger
	slowThreshold time.Duration

	mu             sync.Mutex
	size           uint16
	descAddr       uint64
	availAddr      uint64
	usedAddr       uint64
	logAddr        uint64
	hasNum         bool
	hasAddr        bool
	enabled        bool
	enableExplicit bool
	features       uint64
	lastAvailIdx   uint16
	kickFD         int
	callFD         int
	errFD          int

	kickWait   *kickWaiter
	stopCh     chan struct{}
	workerDone chan struct{}
	running    bool

	reqBuf []parsedBlkReq
	resBuf []completedReq
}

func newVirtQueue(index uint32, backend BlockBackend, mem *MemoryTable, maxQueueSize uint16) *virtQueue {
	return &virtQueue{
		index:        index,
		backend:      backend,
		mem:          mem,
		maxQueueSize: maxQueueSize,
		logger:       slog.New(slog.DiscardHandler),
		enabled:      true,
		kickFD:       -1,
		callFD:       -1,
		errFD:        -1,
	}
}

func (q *virtQueue) setFeatures(features uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.features = features
	q.syncWorkerLocked()
}

func (q *virtQueue) setProtocolFeaturesNegotiated() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.enableExplicit {
		q.stopWorkerLocked()
		q.enabled = false
	}
}

func (q *virtQueue) setNum(num uint32) error {
	if num == 0 || num > uint32(q.maxQueueSize) || num&(num-1) != 0 {
		return fmt.Errorf("%w: invalid vring num %d", ErrProtocol, num)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.size = uint16(num)
	q.hasNum = true
	q.syncWorkerLocked()
	return nil
}

func (q *virtQueue) setAddr(addr VhostUserVringAddr) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.descAddr = addr.DescUserAddr
	q.availAddr = addr.AvailUserAddr
	q.usedAddr = addr.UsedUserAddr
	q.logAddr = addr.LogGuestAddr
	q.hasAddr = true
	if q.hasNum && q.mem.Count() > 0 {
		q.mem.RLock()
		_, derr := q.mem.SliceHVA(q.descAddr, uint64(q.size)*VirtqDescSize)
		_, aerr := q.mem.SliceHVA(q.availAddr, 6+2*uint64(q.size))
		_, uerr := q.mem.SliceHVA(q.usedAddr, 6+8*uint64(q.size))
		q.mem.RUnlock()
		if derr != nil || aerr != nil || uerr != nil {
			q.hasAddr = false
			return fmt.Errorf("%w: invalid vring addresses", ErrInvalidMemory)
		}
	}
	q.syncWorkerLocked()
	return nil
}

func (q *virtQueue) setBase(base uint32) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.lastAvailIdx = uint16(base)
	q.syncWorkerLocked()
}

func (q *virtQueue) getBase() uint32 {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	q.enabled = false
	return uint32(q.lastAvailIdx)
}

func (q *virtQueue) setEnable(enabled bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.enableExplicit = true
	if q.enabled == enabled {
		q.syncWorkerLocked()
		return
	}
	q.stopWorkerLocked()
	q.enabled = enabled
	q.syncWorkerLocked()
}

func (q *virtQueue) setKickFD(fd int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	if q.kickFD >= 0 {
		closeFD(q.kickFD)
	}
	q.kickFD = fd
	q.syncWorkerLocked()
}

func (q *virtQueue) setCallFD(fd int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	if q.callFD >= 0 {
		closeFD(q.callFD)
	}
	q.callFD = fd
	q.syncWorkerLocked()
}

func (q *virtQueue) setErrFD(fd int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.errFD >= 0 {
		closeFD(q.errFD)
	}
	q.errFD = fd
}

func (q *virtQueue) notifyMemoryUpdated() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.syncWorkerLocked()
}

func (q *virtQueue) reset(defaultEnabled bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
	closeFD(q.kickFD)
	closeFD(q.callFD)
	closeFD(q.errFD)
	q.kickFD = -1
	q.callFD = -1
	q.errFD = -1
	q.size = 0
	q.descAddr = 0
	q.availAddr = 0
	q.usedAddr = 0
	q.logAddr = 0
	q.hasNum = false
	q.hasAddr = false
	q.enabled = defaultEnabled
	q.enableExplicit = false
	q.lastAvailIdx = 0
}

func (q *virtQueue) stop() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopWorkerLocked()
}

func (q *virtQueue) isRunnableLocked() bool {
	return q.enabled && q.hasNum && q.hasAddr && q.kickFD >= 0 && q.mem.Count() > 0
}

func (q *virtQueue) syncWorkerLocked() {
	if !q.isRunnableLocked() {
		q.stopWorkerLocked()
		return
	}
	if q.running {
		return
	}
	waiter, err := newKickWaiter(q.kickFD)
	if err != nil {
		return
	}
	done := make(chan struct{})
	stopCh := make(chan struct{})
	q.kickWait = waiter
	q.stopCh = stopCh
	q.workerDone = done
	q.running = true
	callFD := q.callFD
	qSize := q.size
	descAddr := q.descAddr
	availAddr := q.availAddr
	usedAddr := q.usedAddr
	features := q.features
	go q.runWorker(callFD, qSize, descAddr, availAddr, usedAddr, features, waiter, done)
}

func (q *virtQueue) stopWorkerLocked() {
	if !q.running {
		return
	}
	waiter := q.kickWait
	stopCh := q.stopCh
	done := q.workerDone
	q.running = false
	q.kickWait = nil
	q.stopCh = nil
	q.workerDone = nil
	if stopCh != nil {
		close(stopCh)
	}
	waiter.stop()
	q.mu.Unlock()
	<-done
	waiter.close()
	q.mu.Lock()
}

func (q *virtQueue) waitRateLimit(ops, bytes int64) bool {
	if q.limiter == nil {
		return true
	}
	q.mu.Lock()
	stopCh := q.stopCh
	q.mu.Unlock()
	return q.limiter.wait(ops, bytes, stopCh)
}

func (q *virtQueue) runWorker(
	callFD int,
	qSize uint16,
	descAddr uint64,
	availAddr uint64,
	usedAddr uint64,
	features uint64,
	waiter *kickWaiter,
	done chan struct{},
) {
	defer close(done)
	eventIdx := (features & VirtioFRingEventIdx) != 0
	q.drainLoop(callFD, qSize, descAddr, availAddr, usedAddr, eventIdx)
	for {
		kicked, stopped, err := waiter.wait()
		if err != nil && !stopped && q.logger != nil {
			q.logger.Error("vhostblk.kick_wait_failed", "queue", q.index, "error", err)
		}
		if stopped || err != nil {
			return
		}
		if kicked {
			q.drainLoop(callFD, qSize, descAddr, availAddr, usedAddr, eventIdx)
		}
	}
}

func (q *virtQueue) drainLoop(
	callFD int,
	qSize uint16,
	descAddr uint64,
	availAddr uint64,
	usedAddr uint64,
	eventIdx bool,
) {
	for {
		processed := q.drainOnce(callFD, qSize, descAddr, availAddr, usedAddr, eventIdx)
		if !processed {
			return
		}
	}
}

type parsedBlkReq struct {
	head         uint16
	header       virtioBlkReqHeader
	readChunks   [][]byte
	writeChunks  [][]byte
	statusByte   []byte
	malformed    bool
	noStatusByte bool
}

type completedReq struct {
	head    uint16
	usedLen uint32
}

func (q *virtQueue) drainOnce(
	callFD int,
	qSize uint16,
	descAddr uint64,
	availAddr uint64,
	usedAddr uint64,
	eventIdx bool,
) bool {
	q.mem.RLock()
	defer q.mem.RUnlock()

	descSlice, err := q.mem.SliceHVA(descAddr, uint64(qSize)*VirtqDescSize)
	if err != nil {
		return false
	}
	availSlice, err := q.mem.SliceHVA(availAddr, 6+2*uint64(qSize))
	if err != nil {
		return false
	}
	usedSlice, err := q.mem.SliceHVA(usedAddr, 6+8*uint64(qSize))
	if err != nil {
		return false
	}

	availIdx := readRingIdx(availSlice)
	availCount := uint16(availIdx - q.lastAvailIdx)
	if availCount == 0 {
		if eventIdx {
			writeEventIdx(usedSlice, 4+8*int(qSize), q.lastAvailIdx)
			if readRingIdx(availSlice) != q.lastAvailIdx {
				return true
			}
		}
		return false
	}
	if availCount > qSize {
		availCount = qSize
	}

	if cap(q.reqBuf) < int(availCount) {
		q.reqBuf = make([]parsedBlkReq, 0, availCount)
	} else {
		q.reqBuf = q.reqBuf[:0]
	}
	for i := uint16(0); i < availCount; i++ {
		ringSlot := int((q.lastAvailIdx + i) % qSize)
		head := binary.LittleEndian.Uint16(availSlice[4+ringSlot*2 : 6+ringSlot*2])
		q.reqBuf = append(q.reqBuf, q.parseChain(descSlice, qSize, head))
	}
	q.lastAvailIdx += availCount

	if cap(q.resBuf) < len(q.reqBuf) {
		q.resBuf = make([]completedReq, len(q.reqBuf))
	} else {
		q.resBuf = q.resBuf[:len(q.reqBuf)]
	}
	q.executeBatch(q.reqBuf, q.resBuf)
	clear(q.reqBuf)
	q.reqBuf = q.reqBuf[:0]

	oldUsedIdx := readRingIdx(usedSlice)
	newUsedIdx := oldUsedIdx
	for _, res := range q.resBuf {
		slot := int(newUsedIdx % qSize)
		elemOff := 4 + slot*8
		storeUint32Aligned(usedSlice[elemOff:elemOff+4], uint32(res.head))
		storeUint32Aligned(usedSlice[elemOff+4:elemOff+8], res.usedLen)
		newUsedIdx++
	}
	q.resBuf = q.resBuf[:0]
	writeRingIdx(usedSlice, newUsedIdx)

	if eventIdx {
		writeEventIdx(usedSlice, 4+8*int(qSize), q.lastAvailIdx)
	}

	if shouldNotifyGuest(availSlice, qSize, oldUsedIdx, newUsedIdx, eventIdx) && callFD >= 0 {
		_ = signalEventFD(callFD)
	}
	return readRingIdx(availSlice) != q.lastAvailIdx
}

func (q *virtQueue) acquireIOWorkers(want int) int {
	if want <= 0 {
		return 0
	}
	if q.ioSem == nil {
		return want
	}
	acquired := 0
	for acquired < want {
		select {
		case q.ioSem <- struct{}{}:
			acquired++
		default:
			return acquired
		}
	}
	return acquired
}

func (q *virtQueue) releaseIOWorker() {
	if q.ioSem != nil {
		<-q.ioSem
	}
}

func (q *virtQueue) executeBatch(reqs []parsedBlkReq, results []completedReq) {
	start := 0
	for start < len(reqs) {
		if !reqs[start].malformed && reqs[start].header.reqType == VirtioBlkTFlush {
			results[start] = q.executeRequest(&reqs[start])
			start++
			continue
		}
		end := start + 1
		for end < len(reqs) && (reqs[end].malformed || reqs[end].header.reqType != VirtioBlkTFlush) {
			end++
		}
		count := end - start
		if count == 1 {
			results[start] = q.executeRequest(&reqs[start])
		} else {
			maxHelpers := count - 1
			if maxHelpers > maxBatchConcurrency-1 {
				maxHelpers = maxBatchConcurrency - 1
			}
			helpers := q.acquireIOWorkers(maxHelpers)
			if helpers == 0 {
				for i := start; i < end; i++ {
					results[i] = q.executeRequest(&reqs[i])
				}
			} else {
				var next atomic.Int64
				var wg sync.WaitGroup
				run := func() {
					for {
						idx := int(next.Add(1) - 1)
						if idx >= count {
							return
						}
						pos := start + idx
						results[pos] = q.executeRequest(&reqs[pos])
					}
				}
				wg.Add(helpers)
				for w := 0; w < helpers; w++ {
					go func() {
						defer wg.Done()
						defer q.releaseIOWorker()
						run()
					}()
				}
				run()
				wg.Wait()
			}
		}
		start = end
	}
}

func (q *virtQueue) parseChain(descSlice []byte, qSize uint16, head uint16) parsedBlkReq {
	req := parsedBlkReq{head: head}
	if head >= qSize {
		req.malformed = true
		req.noStatusByte = true
		return req
	}

	var readChunks [][]byte
	var writeChunks [][]byte

	appendDesc := func(d virtqDesc) bool {
		if d.len == 0 {
			return true
		}
		chunks, err := q.mem.MapGPA(d.addr, uint64(d.len))
		if err != nil {
			return false
		}
		if d.flags&VringDescFWrite != 0 {
			writeChunks = append(writeChunks, chunks...)
		} else {
			readChunks = append(readChunks, chunks...)
		}
		return true
	}

	idx := head
	for steps := 0; steps < int(qSize); steps++ {
		if idx >= qSize {
			req.malformed = true
			break
		}
		off := int(idx) * VirtqDescSize
		d := decodeVirtqDesc(descSlice[off : off+VirtqDescSize])
		if d.flags&VringDescFIndirect != 0 {
			if d.len == 0 || d.len%VirtqDescSize != 0 || d.len/VirtqDescSize > maxIndirectDescs {
				req.malformed = true
				break
			}
			indirectBuf := make([]byte, d.len)
			if err := q.mem.ReadGPA(d.addr, indirectBuf); err != nil {
				req.malformed = true
				break
			}
			indirectCount := int(d.len) / VirtqDescSize
			subIdx := uint16(0)
			for subSteps := 0; subSteps < indirectCount; subSteps++ {
				if int(subIdx) >= indirectCount {
					req.malformed = true
					break
				}
				subOff := int(subIdx) * VirtqDescSize
				sd := decodeVirtqDesc(indirectBuf[subOff : subOff+VirtqDescSize])
				if sd.flags&VringDescFIndirect != 0 {
					req.malformed = true
					break
				}
				if !appendDesc(sd) {
					req.malformed = true
					break
				}
				if sd.flags&VringDescFNext == 0 {
					break
				}
				subIdx = sd.next
				if subSteps+1 == indirectCount {
					req.malformed = true
				}
			}
			break
		}
		if !appendDesc(d) {
			req.malformed = true
			break
		}
		if d.flags&VringDescFNext == 0 {
			break
		}
		idx = d.next
		if steps+1 == int(qSize) {
			req.malformed = true
		}
	}

	statusByte, dataWrites, ok := splitTrailingStatusByte(writeChunks)
	if !ok {
		req.malformed = true
		req.noStatusByte = true
		return req
	}
	req.statusByte = statusByte
	req.writeChunks = dataWrites

	if req.malformed {
		return req
	}

	var hdrBuf [VirtioBlkReqHeaderSize]byte
	remReads, ok := consumePrefixBytes(readChunks, hdrBuf[:])
	if !ok {
		req.malformed = true
		return req
	}
	req.header = decodeVirtioBlkReqHeader(hdrBuf[:])
	req.readChunks = remReads
	return req
}

func splitTrailingStatusByte(chunks [][]byte) ([]byte, [][]byte, bool) {
	for i := len(chunks) - 1; i >= 0; i-- {
		if len(chunks[i]) == 0 {
			continue
		}
		c := chunks[i]
		status := c[len(c)-1:]
		if len(c) == 1 {
			return status, chunks[:i], true
		}
		out := make([][]byte, i+1)
		copy(out, chunks[:i])
		out[i] = c[:len(c)-1]
		return status, out, true
	}
	return nil, nil, false
}

func consumePrefixBytes(chunks [][]byte, dst []byte) ([][]byte, bool) {
	need := len(dst)
	got := 0
	for i, c := range chunks {
		if len(c) == 0 {
			continue
		}
		take := need - got
		if take > len(c) {
			take = len(c)
		}
		copy(dst[got:got+take], c[:take])
		got += take
		if got == need {
			if take == len(c) {
				return chunks[i+1:], true
			}
			rem := make([][]byte, 0, len(chunks)-i)
			rem = append(rem, c[take:])
			rem = append(rem, chunks[i+1:]...)
			return rem, true
		}
	}
	return nil, false
}

func (q *virtQueue) executeRequest(req *parsedBlkReq) completedReq {
	if req.noStatusByte {
		return completedReq{head: req.head, usedLen: 0}
	}
	if req.malformed {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}

	stats := q.stats
	if stats != nil {
		stats.inflight.Add(1)
	}
	var start time.Time
	if stats != nil || q.slowThreshold > 0 {
		start = time.Now()
	}

	var res completedReq
	var ioBytes int64
	var opName string
	switch req.header.reqType {
	case VirtioBlkTIn:
		opName = "read"
		res = q.handleRead(req)
		if res.usedLen > 1 {
			ioBytes = int64(res.usedLen - 1)
		}
	case VirtioBlkTOut:
		opName = "write"
		ioBytes = totalChunkBytes(req.readChunks)
		res = q.handleWrite(req)
	case VirtioBlkTFlush:
		opName = "flush"
		res = q.handleFlush(req)
	case VirtioBlkTGetID:
		opName = "get_id"
		res = q.handleGetID(req)
	case VirtioBlkTDiscard:
		opName = "discard"
		res = q.handleDiscard(req)
	default:
		opName = "unknown"
		req.statusByte[0] = VirtioBlkSUnsupp
		res = completedReq{head: req.head, usedLen: 1}
	}

	var elapsed time.Duration
	if stats != nil || q.slowThreshold > 0 {
		elapsed = time.Since(start)
	}
	statusByte := req.statusByte[0]
	if stats != nil {
		stats.inflight.Add(-1)
		isErr := statusByte != VirtioBlkSOK
		switch req.header.reqType {
		case VirtioBlkTIn:
			stats.readOps.Add(1)
			if isErr {
				stats.readErrors.Add(1)
			} else if ioBytes > 0 {
				stats.readBytes.Add(ioBytes)
			}
			stats.readDur.observe(elapsed)
		case VirtioBlkTOut:
			stats.writeOps.Add(1)
			if isErr {
				stats.writeErrors.Add(1)
			} else if ioBytes > 0 {
				stats.writeBytes.Add(ioBytes)
			}
			stats.writeDur.observe(elapsed)
		case VirtioBlkTFlush:
			stats.flushOps.Add(1)
			if isErr {
				stats.flushErrors.Add(1)
			}
			stats.flushDur.observe(elapsed)
		case VirtioBlkTDiscard:
			stats.discardOps.Add(1)
			if isErr {
				stats.discardErrors.Add(1)
			}
		}
	}
	if q.slowThreshold > 0 && elapsed >= q.slowThreshold && q.logger != nil {
		q.logger.Warn("vhostblk.slow_io",
			"queue", q.index,
			"op", opName,
			"bytes", ioBytes,
			"duration_ms", elapsed.Milliseconds(),
			"status", statusByte,
		)
	}
	return res
}

func totalChunkBytes(chunks [][]byte) int64 {
	var total int64
	for _, c := range chunks {
		total += int64(len(c))
	}
	return total
}

func (q *virtQueue) handleRead(req *parsedBlkReq) completedReq {
	if req.header.sector > math.MaxInt64/VirtioBlkSectorSize {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	off := int64(req.header.sector) * VirtioBlkSectorSize
	total := totalChunkBytes(req.writeChunks)
	devSize := q.backend.Size()
	if off < 0 || total < 0 || off > devSize || total > devSize-off {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}

	nonEmpty := 0
	var singleChunk []byte
	for _, chunk := range req.writeChunks {
		if len(chunk) > 0 {
			nonEmpty++
			singleChunk = chunk
		}
	}
	if nonEmpty == 0 {
		req.statusByte[0] = VirtioBlkSOK
		return completedReq{head: req.head, usedLen: 1}
	}
	if !q.waitRateLimit(1, total) {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	if nonEmpty == 1 {
		n, err := q.backend.ReadAt(singleChunk, off)
		if (err != nil && !(errors.Is(err, io.EOF) && n == len(singleChunk))) || n != len(singleChunk) {
			req.statusByte[0] = VirtioBlkSIOErr
			return completedReq{head: req.head, usedLen: 1}
		}
		req.statusByte[0] = VirtioBlkSOK
		return completedReq{head: req.head, usedLen: uint32(n) + 1}
	}

	ioBuf := getCoalesceBuf()
	defer putCoalesceBuf(ioBuf)
	buf := ioBuf.buf

	var written uint32
	ci := 0
	chunkOff := 0
	remaining := total
	for remaining > 0 {
		winLen := len(buf)
		if remaining < int64(winLen) {
			winLen = int(remaining)
		}
		n, err := q.backend.ReadAt(buf[:winLen], off)
		if (err != nil && !(errors.Is(err, io.EOF) && n == winLen)) || n != winLen {
			req.statusByte[0] = VirtioBlkSIOErr
			return completedReq{head: req.head, usedLen: 1}
		}
		pos := 0
		for pos < winLen {
			for len(req.writeChunks[ci]) == 0 || chunkOff == len(req.writeChunks[ci]) {
				ci++
				chunkOff = 0
			}
			copied := copy(req.writeChunks[ci][chunkOff:], buf[pos:winLen])
			chunkOff += copied
			pos += copied
		}
		off += int64(winLen)
		remaining -= int64(winLen)
		written += uint32(winLen)
	}
	req.statusByte[0] = VirtioBlkSOK
	return completedReq{head: req.head, usedLen: written + 1}
}

func (q *virtQueue) handleWrite(req *parsedBlkReq) completedReq {
	if q.backend.ReadOnly() {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	if req.header.sector > math.MaxInt64/VirtioBlkSectorSize {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	off := int64(req.header.sector) * VirtioBlkSectorSize
	total := totalChunkBytes(req.readChunks)
	devSize := q.backend.Size()
	if off < 0 || total < 0 || off > devSize || total > devSize-off {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}

	nonEmpty := 0
	var singleChunk []byte
	for _, chunk := range req.readChunks {
		if len(chunk) > 0 {
			nonEmpty++
			singleChunk = chunk
		}
	}
	if nonEmpty == 0 {
		req.statusByte[0] = VirtioBlkSOK
		return completedReq{head: req.head, usedLen: 1}
	}
	if !q.waitRateLimit(1, total) {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	if nonEmpty == 1 {
		n, err := q.backend.WriteAt(singleChunk, off)
		if err != nil || n != len(singleChunk) {
			req.statusByte[0] = VirtioBlkSIOErr
			return completedReq{head: req.head, usedLen: 1}
		}
		req.statusByte[0] = VirtioBlkSOK
		return completedReq{head: req.head, usedLen: 1}
	}

	ioBuf := getCoalesceBuf()
	defer putCoalesceBuf(ioBuf)
	buf := ioBuf.buf

	ci := 0
	chunkOff := 0
	remaining := total
	for remaining > 0 {
		winLen := len(buf)
		if remaining < int64(winLen) {
			winLen = int(remaining)
		}
		pos := 0
		for pos < winLen {
			for len(req.readChunks[ci]) == 0 || chunkOff == len(req.readChunks[ci]) {
				ci++
				chunkOff = 0
			}
			copied := copy(buf[pos:winLen], req.readChunks[ci][chunkOff:])
			chunkOff += copied
			pos += copied
		}
		n, err := q.backend.WriteAt(buf[:winLen], off)
		if err != nil || n != winLen {
			req.statusByte[0] = VirtioBlkSIOErr
			return completedReq{head: req.head, usedLen: 1}
		}
		off += int64(winLen)
		remaining -= int64(winLen)
	}
	req.statusByte[0] = VirtioBlkSOK
	return completedReq{head: req.head, usedLen: 1}
}

func (q *virtQueue) handleFlush(req *parsedBlkReq) completedReq {
	if !q.waitRateLimit(1, 0) {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	if err := q.backend.Flush(); err != nil {
		if errors.Is(err, ErrUnsupported) {
			req.statusByte[0] = VirtioBlkSUnsupp
		} else {
			req.statusByte[0] = VirtioBlkSIOErr
		}
		return completedReq{head: req.head, usedLen: 1}
	}
	req.statusByte[0] = VirtioBlkSOK
	return completedReq{head: req.head, usedLen: 1}
}

func (q *virtQueue) handleGetID(req *parsedBlkReq) completedReq {
	if !q.waitRateLimit(1, 0) {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	var idBuf [MaxBlockIDBytes]byte
	copy(idBuf[:], q.backend.ID())
	rem := idBuf[:]
	var copied uint32
	for _, chunk := range req.writeChunks {
		if len(rem) == 0 {
			break
		}
		n := copy(chunk, rem)
		rem = rem[n:]
		copied += uint32(n)
	}
	req.statusByte[0] = VirtioBlkSOK
	return completedReq{head: req.head, usedLen: copied + 1}
}

func (q *virtQueue) handleDiscard(req *parsedBlkReq) completedReq {
	if q.backend.ReadOnly() {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	total := totalChunkBytes(req.readChunks)
	if total <= 0 || total > maxDiscardPayloadBytes || total%VirtioBlkDiscardSegSize != 0 {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	var payloadBuf [maxDiscardPayloadBytes]byte
	pos := 0
	for _, c := range req.readChunks {
		pos += copy(payloadBuf[pos:], c)
	}
	payload := payloadBuf[:pos]
	if !q.waitRateLimit(1, int64(len(payload))) {
		req.statusByte[0] = VirtioBlkSIOErr
		return completedReq{head: req.head, usedLen: 1}
	}
	devSize := q.backend.Size()
	for pos := 0; pos < len(payload); pos += VirtioBlkDiscardSegSize {
		segSector := binary.LittleEndian.Uint64(payload[pos : pos+8])
		numSectors := binary.LittleEndian.Uint32(payload[pos+8 : pos+12])
		flags := binary.LittleEndian.Uint32(payload[pos+12 : pos+16])
		if flags != 0 {
			req.statusByte[0] = VirtioBlkSUnsupp
			return completedReq{head: req.head, usedLen: 1}
		}
		if segSector > math.MaxInt64/VirtioBlkSectorSize {
			req.statusByte[0] = VirtioBlkSIOErr
			return completedReq{head: req.head, usedLen: 1}
		}
		off := int64(segSector) * VirtioBlkSectorSize
		length := int64(numSectors) * VirtioBlkSectorSize
		if off < 0 || length < 0 || off > devSize || length > devSize-off {
			req.statusByte[0] = VirtioBlkSIOErr
			return completedReq{head: req.head, usedLen: 1}
		}
		if err := q.backend.Discard(off, length); err != nil {
			if errors.Is(err, ErrUnsupported) {
				req.statusByte[0] = VirtioBlkSUnsupp
			} else {
				req.statusByte[0] = VirtioBlkSIOErr
			}
			return completedReq{head: req.head, usedLen: 1}
		}
	}
	req.statusByte[0] = VirtioBlkSOK
	return completedReq{head: req.head, usedLen: 1}
}

var atomicFence uint32

func loadUint32Aligned(b []byte) uint32 {
	ptr := unsafe.Pointer(&b[0])
	if uintptr(ptr)%4 == 0 {
		return atomic.LoadUint32((*uint32)(ptr))
	}
	_ = atomic.LoadUint32(&atomicFence)
	return binary.LittleEndian.Uint32(b[:4])
}

func storeUint32Aligned(b []byte, v uint32) {
	ptr := unsafe.Pointer(&b[0])
	if uintptr(ptr)%4 == 0 {
		atomic.StoreUint32((*uint32)(ptr), v)
		return
	}
	binary.LittleEndian.PutUint32(b[:4], v)
	atomic.AddUint32(&atomicFence, 1)
}

func readRingHeader(ring []byte) (uint16, uint16) {
	word := loadUint32Aligned(ring[0:4])
	return uint16(word & 0xffff), uint16(word >> 16)
}

func readRingIdx(ring []byte) uint16 {
	_, idx := readRingHeader(ring)
	return idx
}

func writeRingIdx(ring []byte, idx uint16) {
	flags, _ := readRingHeader(ring)
	word := uint32(flags) | (uint32(idx) << 16)
	storeUint32Aligned(ring[0:4], word)
}

func writeEventIdx(ring []byte, offset int, val uint16) {
	binary.LittleEndian.PutUint16(ring[offset:offset+2], val)
	atomic.AddUint32(&atomicFence, 1)
}

func vringNeedEvent(eventIdx, newIdx, oldIdx uint16) bool {
	return uint16(newIdx-eventIdx-1) < uint16(newIdx-oldIdx)
}

func shouldNotifyGuest(availSlice []byte, qSize uint16, oldUsedIdx, newUsedIdx uint16, eventIdx bool) bool {
	if eventIdx {
		_ = atomic.LoadUint32(&atomicFence)
		usedEvent := binary.LittleEndian.Uint16(availSlice[4+2*int(qSize) : 6+2*int(qSize)])
		return vringNeedEvent(usedEvent, newUsedIdx, oldUsedIdx)
	}
	flags, _ := readRingHeader(availSlice)
	return (flags & VringAvailFNoInterrupt) == 0
}
