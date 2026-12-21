package vhostblk

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
)

type udsDriver struct {
	cfg   driverConfig
	ioSem chan struct{}
	stats driverStats
}

func (d *udsDriver) Stats() Stats {
	return d.stats.snapshot()
}

func (d *udsDriver) Serve(ctx context.Context, socketPath string, backend BlockBackend) (Server, error) {
	if !platformSupported {
		return nil, ErrUnsupported
	}
	if socketPath == "" || backend == nil || backend.Size() < 0 {
		return nil, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if fi, err := os.Lstat(socketPath); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%w: path exists and is not a socket", ErrInvalidArgument)
		}
		if err := os.Remove(socketPath); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	addr := &net.UnixAddr{Name: socketPath, Net: "unix"}
	ln, err := net.ListenUnix("unix", addr)
	if err != nil {
		return nil, err
	}
	mode := d.cfg.socketMode
	if mode == 0 {
		mode = 0o600
	}
	if err := os.Chmod(socketPath, mode); err != nil {
		_ = ln.Close()
		_ = os.Remove(socketPath)
		return nil, err
	}
	if d.cfg.socketGID >= 0 {
		if err := os.Chown(socketPath, -1, d.cfg.socketGID); err != nil {
			_ = ln.Close()
			_ = os.Remove(socketPath)
			return nil, err
		}
	}

	srvCtx, cancel := context.WithCancel(ctx)
	s := &udsServer{
		socketPath: socketPath,
		backend:    backend,
		cfg:        d.cfg,
		ioSem:      d.ioSem,
		stats:      &d.stats,
		ln:         ln,
		cancel:     cancel,
		activeConn: make(map[*net.UnixConn]struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop(srvCtx)
	go func() {
		<-srvCtx.Done()
		_ = s.Close()
	}()
	return s, nil
}

type udsServer struct {
	socketPath string
	backend    BlockBackend
	cfg        driverConfig
	ioSem      chan struct{}
	stats      *driverStats
	ln         *net.UnixListener
	cancel     context.CancelFunc

	mu         sync.Mutex
	closed     bool
	activeConn map[*net.UnixConn]struct{}
	wg         sync.WaitGroup
}

func (s *udsServer) SocketPath() string {
	return s.socketPath
}

func (s *udsServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.cancel()
	err := s.ln.Close()
	for conn := range s.activeConn {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	if rmErr := os.Remove(s.socketPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) && err == nil {
		err = rmErr
	}
	return err
}

func (s *udsServer) acceptLoop(ctx context.Context) {
	defer s.wg.Done()
	for {
		conn, err := s.ln.AcceptUnix()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.activeConn[conn] = struct{}{}
		s.mu.Unlock()

		s.serveConn(ctx, conn)

		s.mu.Lock()
		delete(s.activeConn, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}
}

func (s *udsServer) serveConn(ctx context.Context, conn *net.UnixConn) {
	sess := newVhostSession(conn, s.backend, s.cfg, s.ioSem, s.stats)
	defer sess.close()
	for {
		if ctx.Err() != nil {
			return
		}
		hdr, payload, fds, err := readVhostMessage(conn)
		if err != nil {
			return
		}
		if err := sess.handleMessage(hdr, payload, fds); err != nil {
			return
		}
	}
}

func readVhostMessage(conn *net.UnixConn) (VhostUserHeader, []byte, []int, error) {
	var hdrBuf [VhostUserHeaderSize]byte
	hdrFDs, err := readExactWithFDs(conn, hdrBuf[:])
	if err != nil {
		return VhostUserHeader{}, nil, nil, err
	}
	hdr, err := decodeVhostUserHeader(hdrBuf[:])
	if err != nil {
		closeFDs(hdrFDs)
		return VhostUserHeader{}, nil, nil, err
	}
	if hdr.Flags&VhostUserVersionMask != VhostUserVersion {
		closeFDs(hdrFDs)
		return VhostUserHeader{}, nil, nil, fmt.Errorf("%w: unsupported version %d", ErrProtocol, hdr.Flags&VhostUserVersionMask)
	}
	if hdr.Size > VhostUserMaxPayloadSize {
		closeFDs(hdrFDs)
		return VhostUserHeader{}, nil, nil, fmt.Errorf("%w: payload size %d exceeds max", ErrProtocol, hdr.Size)
	}
	if hdr.Size == 0 {
		return hdr, nil, hdrFDs, nil
	}
	payload := make([]byte, hdr.Size)
	payloadFDs, err := readExactWithFDs(conn, payload)
	if err != nil {
		closeFDs(hdrFDs)
		return VhostUserHeader{}, nil, nil, err
	}
	fds := append(hdrFDs, payloadFDs...)
	return hdr, payload, fds, nil
}

func readExactWithFDs(conn *net.UnixConn, buf []byte) ([]int, error) {
	var allFDs []int
	got := 0
	for got < len(buf) {
		n, fds, err := recvUnixMsg(conn, buf[got:])
		if len(fds) > 0 {
			allFDs = append(allFDs, fds...)
		}
		if err != nil {
			closeFDs(allFDs)
			return nil, err
		}
		got += n
	}
	return allFDs, nil
}

type vhostSession struct {
	conn             *net.UnixConn
	backend          BlockBackend
	cfg              driverConfig
	mem              *MemoryTable
	queues           []*virtQueue
	features         uint64
	protocolFeatures uint64
	deviceStatus     uint64
	ownerSet         bool
}

func newVhostSession(conn *net.UnixConn, backend BlockBackend, cfg driverConfig, ioSem chan struct{}, stats *driverStats) *vhostSession {
	mem := NewMemoryTable()
	limiter := newIORateLimiter(cfg.iopsPerSec, cfg.bytesPerSec)
	logger := cfg.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	queues := make([]*virtQueue, cfg.numQueues)
	for i := uint32(0); i < cfg.numQueues; i++ {
		q := newVirtQueue(i, backend, mem, cfg.maxQueueSize)
		q.limiter = limiter
		q.ioSem = ioSem
		q.stats = stats
		q.logger = logger
		q.slowThreshold = cfg.slowBlockThreshold
		queues[i] = q
	}
	return &vhostSession{
		conn:    conn,
		backend: backend,
		cfg:     cfg,
		mem:     mem,
		queues:  queues,
	}
}

func (s *vhostSession) close() {
	for _, q := range s.queues {
		q.reset(false)
	}
	s.mem.Clear()
}

func (s *vhostSession) replyAckEnabled(hdr VhostUserHeader) bool {
	return (s.protocolFeatures&VhostUserProtocolFReplyAck) != 0 && (hdr.Flags&VhostUserNeedReply) != 0
}

func (s *vhostSession) writeReply(req uint32, payload []byte) error {
	hdr := VhostUserHeader{
		Request: req,
		Flags:   VhostUserVersion | VhostUserReplyFlag,
		Size:    uint32(len(payload)),
	}
	msg := make([]byte, VhostUserHeaderSize+len(payload))
	copy(msg[0:VhostUserHeaderSize], hdr.MarshalBinary())
	copy(msg[VhostUserHeaderSize:], payload)
	return sendUnixMsg(s.conn, msg, nil)
}

func (s *vhostSession) writeU64Reply(req uint32, val uint64) error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], val)
	return s.writeReply(req, buf[:])
}

func (s *vhostSession) maybeReplyAck(hdr VhostUserHeader, opErr error) error {
	if !s.replyAckEnabled(hdr) {
		return opErr
	}
	var ack uint64
	if opErr != nil {
		ack = 1
	}
	return s.writeU64Reply(hdr.Request, ack)
}

func (s *vhostSession) getQueue(idx uint32) (*virtQueue, error) {
	if idx >= uint32(len(s.queues)) {
		return nil, fmt.Errorf("%w: invalid queue index %d", ErrProtocol, idx)
	}
	return s.queues[idx], nil
}

func (s *vhostSession) handleMessage(hdr VhostUserHeader, payload []byte, fds []int) error {
	switch hdr.Request {
	case VhostUserGetFeatures:
		closeFDs(fds)
		return s.writeU64Reply(hdr.Request, supportedDeviceFeatures(s.backend, s.cfg.numQueues))

	case VhostUserSetFeatures:
		closeFDs(fds)
		if len(payload) != 8 {
			return s.maybeReplyAck(hdr, fmt.Errorf("%w: invalid set_features size", ErrProtocol))
		}
		offered := supportedDeviceFeatures(s.backend, s.cfg.numQueues)
		reqFeats := binary.LittleEndian.Uint64(payload)
		if reqFeats&^offered != 0 {
			return s.maybeReplyAck(hdr, fmt.Errorf("%w: unsupported features 0x%x", ErrProtocol, reqFeats&^offered))
		}
		s.features = reqFeats
		for _, q := range s.queues {
			q.setFeatures(s.features)
		}
		return s.maybeReplyAck(hdr, nil)

	case VhostUserSetOwner:
		closeFDs(fds)
		s.ownerSet = true
		return s.maybeReplyAck(hdr, nil)

	case VhostUserResetOwner:
		closeFDs(fds)
		defaultEnabled := s.protocolFeatures == 0
		for _, q := range s.queues {
			q.reset(defaultEnabled)
		}
		s.mem.Clear()
		s.ownerSet = false
		s.deviceStatus = 0
		return s.maybeReplyAck(hdr, nil)

	case VhostUserResetDevice:
		closeFDs(fds)
		defaultEnabled := s.protocolFeatures == 0
		for _, q := range s.queues {
			q.reset(defaultEnabled)
		}
		s.deviceStatus = 0
		return s.maybeReplyAck(hdr, nil)

	case VhostUserSetMemTable:
		err := s.handleSetMemTable(payload, fds)
		return s.maybeReplyAck(hdr, err)

	case VhostUserSetLogBase:
		closeFDs(fds)
		return s.maybeReplyAck(hdr, nil)

	case VhostUserSetLogFD:
		closeFDs(fds)
		return s.maybeReplyAck(hdr, nil)

	case VhostUserSetVringNum:
		closeFDs(fds)
		st, err := decodeVringState(payload)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		q, err := s.getQueue(st.Index)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		err = q.setNum(st.Num)
		return s.maybeReplyAck(hdr, err)

	case VhostUserSetVringAddr:
		closeFDs(fds)
		addr, err := decodeVringAddr(payload)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		q, err := s.getQueue(addr.Index)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		err = q.setAddr(addr)
		return s.maybeReplyAck(hdr, err)

	case VhostUserSetVringBase:
		closeFDs(fds)
		st, err := decodeVringState(payload)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		q, err := s.getQueue(st.Index)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		q.setBase(st.Num)
		return s.maybeReplyAck(hdr, nil)

	case VhostUserGetVringBase:
		closeFDs(fds)
		st, err := decodeVringState(payload)
		if err != nil {
			return err
		}
		q, err := s.getQueue(st.Index)
		if err != nil {
			return err
		}
		resp := VhostUserVringState{
			Index: st.Index,
			Num:   q.getBase(),
		}
		return s.writeReply(hdr.Request, resp.MarshalBinary())

	case VhostUserSetVringKick:
		err := s.handleSetVringFD(payload, fds, func(q *virtQueue, fd int) {
			q.setKickFD(fd)
		})
		return s.maybeReplyAck(hdr, err)

	case VhostUserSetVringCall:
		err := s.handleSetVringFD(payload, fds, func(q *virtQueue, fd int) {
			q.setCallFD(fd)
		})
		return s.maybeReplyAck(hdr, err)

	case VhostUserSetVringErr:
		err := s.handleSetVringFD(payload, fds, func(q *virtQueue, fd int) {
			q.setErrFD(fd)
		})
		return s.maybeReplyAck(hdr, err)

	case VhostUserGetProtocolFeatures:
		closeFDs(fds)
		return s.writeU64Reply(hdr.Request, supportedProtocolFeatures())

	case VhostUserSetProtocolFeatures:
		closeFDs(fds)
		if len(payload) != 8 {
			return s.maybeReplyAck(hdr, fmt.Errorf("%w: invalid set_protocol_features size", ErrProtocol))
		}
		offered := supportedProtocolFeatures()
		reqFeats := binary.LittleEndian.Uint64(payload)
		if reqFeats&^offered != 0 {
			return s.maybeReplyAck(hdr, fmt.Errorf("%w: unsupported protocol features 0x%x", ErrProtocol, reqFeats&^offered))
		}
		s.protocolFeatures = reqFeats
		for _, q := range s.queues {
			q.setProtocolFeaturesNegotiated()
		}
		return s.maybeReplyAck(hdr, nil)

	case VhostUserGetQueueNum:
		closeFDs(fds)
		return s.writeU64Reply(hdr.Request, uint64(len(s.queues)))

	case VhostUserSetVringEnable:
		closeFDs(fds)
		st, err := decodeVringState(payload)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		q, err := s.getQueue(st.Index)
		if err != nil {
			return s.maybeReplyAck(hdr, err)
		}
		q.setEnable(st.Num != 0)
		return s.maybeReplyAck(hdr, nil)

	case VhostUserGetConfig:
		closeFDs(fds)
		return s.handleGetConfig(hdr.Request, payload)

	case VhostUserSetConfig:
		closeFDs(fds)
		return s.maybeReplyAck(hdr, nil)

	case VhostUserGetMaxMemSlots:
		closeFDs(fds)
		return s.writeU64Reply(hdr.Request, MaxMemSlots)

	case VhostUserAddMemRegion:
		err := s.handleAddMemRegion(payload, fds)
		return s.maybeReplyAck(hdr, err)

	case VhostUserRemMemRegion:
		closeFDs(fds)
		err := s.handleRemMemRegion(payload)
		return s.maybeReplyAck(hdr, err)

	case VhostUserSetStatus:
		closeFDs(fds)
		if len(payload) != 8 {
			return s.maybeReplyAck(hdr, fmt.Errorf("%w: invalid set_status size", ErrProtocol))
		}
		s.deviceStatus = binary.LittleEndian.Uint64(payload)
		return s.maybeReplyAck(hdr, nil)

	case VhostUserGetStatus:
		closeFDs(fds)
		return s.writeU64Reply(hdr.Request, s.deviceStatus)

	default:
		closeFDs(fds)
		return fmt.Errorf("%w: unknown request %d", ErrProtocol, hdr.Request)
	}
}

func (s *vhostSession) handleSetMemTable(payload []byte, fds []int) error {
	if len(payload) < 8 {
		closeFDs(fds)
		return fmt.Errorf("%w: short set_mem_table payload", ErrProtocol)
	}
	nregions := binary.LittleEndian.Uint32(payload[0:4])
	expectedSize := 8 + int(nregions)*VhostUserMemoryRegionSize
	if uint64(nregions) > MaxMemSlots || len(payload) != expectedSize {
		closeFDs(fds)
		return fmt.Errorf("%w: invalid set_mem_table size %d for %d regions", ErrProtocol, len(payload), nregions)
	}
	specs := make([]VhostUserMemoryRegion, nregions)
	for i := uint32(0); i < nregions; i++ {
		off := 8 + int(i)*VhostUserMemoryRegionSize
		reg, err := decodeMemoryRegion(payload[off : off+VhostUserMemoryRegionSize])
		if err != nil {
			closeFDs(fds)
			return err
		}
		specs[i] = reg
	}
	if err := s.mem.SetRegions(specs, fds); err != nil {
		return err
	}
	for _, q := range s.queues {
		q.notifyMemoryUpdated()
	}
	return nil
}

func (s *vhostSession) handleAddMemRegion(payload []byte, fds []int) error {
	if len(payload) != VhostUserSingleMemRegSize || len(fds) != 1 {
		closeFDs(fds)
		return fmt.Errorf("%w: invalid add_mem_region payload=%d fds=%d", ErrProtocol, len(payload), len(fds))
	}
	reg, err := decodeMemoryRegion(payload[8:VhostUserSingleMemRegSize])
	if err != nil {
		closeFDs(fds)
		return err
	}
	if err := s.mem.AddRegion(reg, fds[0]); err != nil {
		return err
	}
	for _, q := range s.queues {
		q.notifyMemoryUpdated()
	}
	return nil
}

func (s *vhostSession) handleRemMemRegion(payload []byte) error {
	if len(payload) != VhostUserSingleMemRegSize {
		return fmt.Errorf("%w: invalid rem_mem_region payload=%d", ErrProtocol, len(payload))
	}
	reg, err := decodeMemoryRegion(payload[8:VhostUserSingleMemRegSize])
	if err != nil {
		return err
	}
	return s.mem.RemoveRegion(reg)
}

func (s *vhostSession) handleSetVringFD(payload []byte, fds []int, apply func(q *virtQueue, fd int)) error {
	if len(payload) != 8 {
		closeFDs(fds)
		return fmt.Errorf("%w: invalid vring fd payload size %d", ErrProtocol, len(payload))
	}
	val := binary.LittleEndian.Uint64(payload)
	idx := uint32(val & VhostUserVringIdxMask)
	noFD := (val & VhostUserVringNoFDMask) != 0
	q, err := s.getQueue(idx)
	if err != nil {
		closeFDs(fds)
		return err
	}
	if noFD {
		closeFDs(fds)
		apply(q, -1)
		return nil
	}
	if len(fds) != 1 {
		closeFDs(fds)
		return fmt.Errorf("%w: expected 1 fd for vring %d, got %d", ErrProtocol, idx, len(fds))
	}
	apply(q, fds[0])
	return nil
}

func (s *vhostSession) handleGetConfig(req uint32, payload []byte) error {
	if len(payload) < VhostUserConfigHeaderSize {
		return fmt.Errorf("%w: short get_config payload", ErrProtocol)
	}
	offset := binary.LittleEndian.Uint32(payload[0:4])
	size := binary.LittleEndian.Uint32(payload[4:8])
	flags := binary.LittleEndian.Uint32(payload[8:12])
	if len(payload) != VhostUserConfigHeaderSize && len(payload) != VhostUserConfigHeaderSize+int(size) {
		return fmt.Errorf("%w: invalid get_config payload size %d", ErrProtocol, len(payload))
	}

	cfg := BuildBlkConfig(s.backend, uint16(len(s.queues)), s.cfg.maxQueueSize).MarshalBinary()
	if size == 0 || size > VhostUserConfigMaxSize || uint64(offset)+uint64(size) > uint64(len(cfg)) {
		resp := make([]byte, VhostUserConfigHeaderSize)
		binary.LittleEndian.PutUint32(resp[0:4], offset)
		binary.LittleEndian.PutUint32(resp[4:8], 0)
		binary.LittleEndian.PutUint32(resp[8:12], flags)
		return s.writeReply(req, resp)
	}

	resp := make([]byte, VhostUserConfigHeaderSize+size)
	binary.LittleEndian.PutUint32(resp[0:4], offset)
	binary.LittleEndian.PutUint32(resp[4:8], size)
	binary.LittleEndian.PutUint32(resp[8:12], flags)
	copy(resp[VhostUserConfigHeaderSize:], cfg[offset:offset+size])
	return s.writeReply(req, resp)
}

type mockDriver struct{}

func (d *mockDriver) Serve(ctx context.Context, socketPath string, backend BlockBackend) (Server, error) {
	if socketPath == "" || backend == nil || backend.Size() < 0 {
		return nil, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &mockServer{
		socketPath: socketPath,
		backend:    backend,
	}, nil
}

type mockServer struct {
	socketPath string
	backend    BlockBackend
	mu         sync.Mutex
	closed     bool
}

func (m *mockServer) SocketPath() string {
	return m.socketPath
}

func (m *mockServer) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

var _ io.ReaderAt = BlockBackend(nil)
var _ io.WriterAt = BlockBackend(nil)
var _ StatsProvider = (*udsDriver)(nil)
