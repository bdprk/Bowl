package agentproto

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

const (
	DefaultPort  uint32 = 5200
	IngressPort  uint32 = 5201
	MaxFrameSize        = 32 << 20
)

var (
	ErrNilContext      = errors.New("agentproto: nil context")
	ErrInvalidRequest  = errors.New("agentproto: invalid request")
	ErrClosed          = errors.New("agentproto: closed")
	ErrFrameTooLarge   = errors.New("agentproto: frame too large")
	ErrUnsupported     = errors.New("agentproto: unsupported")
	ErrHandshakeFailed = errors.New("agentproto: vsock handshake failed")
)

type Method string

const (
	MethodHealth    Method = "health"
	MethodBootstrap Method = "bootstrap"
	MethodExec      Method = "exec"
	MethodFreeze    Method = "freeze"
	MethodThaw      Method = "thaw"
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

type Request struct {
	ID      uint64          `json:"id,omitempty"`
	Method  Method          `json:"method"`
	TraceID string          `json:"trace_id,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type Response struct {
	ID     uint64          `json:"id,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
}

type RPCError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

type HealthRequest struct{}

type HealthResponse struct {
	Ready   bool   `json:"ready"`
	Version string `json:"version,omitempty"`
	PID     int    `json:"pid,omitempty"`
}

type BootstrapRequest struct {
	CACertPEM    []byte   `json:"ca_cert_pem,omitempty"`
	ExposedPorts []uint16 `json:"exposed_ports,omitempty"`
}

type BootstrapResponse struct {
	CACertPath   string   `json:"ca_cert_path,omitempty"`
	ExposedPorts []uint16 `json:"exposed_ports,omitempty"`
}

type ExecRequest struct {
	Command   string   `json:"command"`
	Args      []string `json:"args,omitempty"`
	Env       []string `json:"env,omitempty"`
	WorkDir   string   `json:"workdir,omitempty"`
	Stdin     []byte   `json:"stdin,omitempty"`
	TimeoutMs int64    `json:"timeout_ms,omitempty"`
}

type ExecResponse struct {
	ExitCode int    `json:"exit_code"`
	Stdout   []byte `json:"stdout,omitempty"`
	Stderr   []byte `json:"stderr,omitempty"`
	TimedOut bool   `json:"timed_out,omitempty"`
}

type FreezeRequest struct {
	MountPath string `json:"mount_path"`
}

type FreezeResponse struct {
	Frozen    bool   `json:"frozen"`
	MountPath string `json:"mount_path"`
}

type ThawRequest struct {
	MountPath string `json:"mount_path"`
}

type ThawResponse struct {
	Thawed    bool   `json:"thawed"`
	MountPath string `json:"mount_path"`
}

func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) > MaxFrameSize {
		return fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(payload), MaxFrameSize)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if err := writeFull(w, hdr[:]); err != nil {
		return err
	}
	if len(payload) == 0 {
		return nil
	}
	return writeFull(w, payload)
}

func ReadFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if int(n) > MaxFrameSize {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, n, MaxFrameSize)
	}
	if n == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

type Handler interface {
	Health(ctx context.Context, req HealthRequest) (HealthResponse, error)
	Bootstrap(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error)
	Exec(ctx context.Context, req ExecRequest) (ExecResponse, error)
	Freeze(ctx context.Context, req FreezeRequest) (FreezeResponse, error)
	Thaw(ctx context.Context, req ThawRequest) (ThawResponse, error)
}

type HandlerFuncs struct {
	HealthFunc    func(ctx context.Context, req HealthRequest) (HealthResponse, error)
	BootstrapFunc func(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error)
	ExecFunc      func(ctx context.Context, req ExecRequest) (ExecResponse, error)
	FreezeFunc    func(ctx context.Context, req FreezeRequest) (FreezeResponse, error)
	ThawFunc      func(ctx context.Context, req ThawRequest) (ThawResponse, error)
}

func (f HandlerFuncs) Health(ctx context.Context, req HealthRequest) (HealthResponse, error) {
	if f.HealthFunc != nil {
		return f.HealthFunc(ctx, req)
	}
	return HealthResponse{Ready: true}, nil
}

func (f HandlerFuncs) Bootstrap(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error) {
	if f.BootstrapFunc != nil {
		return f.BootstrapFunc(ctx, req)
	}
	return BootstrapResponse{}, nil
}

func (f HandlerFuncs) Exec(ctx context.Context, req ExecRequest) (ExecResponse, error) {
	if f.ExecFunc != nil {
		return f.ExecFunc(ctx, req)
	}
	return ExecResponse{}, ErrUnsupported
}

func (f HandlerFuncs) Freeze(ctx context.Context, req FreezeRequest) (FreezeResponse, error) {
	if f.FreezeFunc != nil {
		return f.FreezeFunc(ctx, req)
	}
	return FreezeResponse{}, ErrUnsupported
}

func (f HandlerFuncs) Thaw(ctx context.Context, req ThawRequest) (ThawResponse, error) {
	if f.ThawFunc != nil {
		return f.ThawFunc(ctx, req)
	}
	return ThawResponse{}, ErrUnsupported
}

type Server struct {
	handler Handler

	mu        sync.Mutex
	closed    bool
	listeners map[net.Listener]struct{}
	conns     map[io.Closer]struct{}
	wg        sync.WaitGroup
}

func NewServer(handler Handler) *Server {
	if handler == nil {
		handler = HandlerFuncs{}
	}
	return &Server{
		handler:   handler,
		listeners: make(map[net.Listener]struct{}),
		conns:     make(map[io.Closer]struct{}),
	}
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if ctx == nil {
		return ErrNilContext
	}
	if ln == nil {
		return ErrInvalidRequest
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return ErrClosed
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.listeners, ln)
		s.mu.Unlock()
		_ = ln.Close()
	}()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = ln.Close()
		case <-stopWatch:
		}
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || ctx.Err() != nil {
				s.wg.Wait()
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return nil
			}
			return err
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			_ = s.ServeConn(ctx, c)
		}(conn)
	}
}

func (s *Server) ServeConn(ctx context.Context, conn io.ReadWriteCloser) error {
	if ctx == nil {
		return ErrNilContext
	}
	if conn == nil {
		return ErrInvalidRequest
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return ErrClosed
	}
	s.conns[conn] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopWatch:
		}
	}()

	for {
		frame, err := ReadFrame(conn)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		resp := s.dispatch(ctx, frame)
		raw, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if err := WriteFrame(conn, raw); err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	listeners := make([]net.Listener, 0, len(s.listeners))
	for ln := range s.listeners {
		listeners = append(listeners, ln)
	}
	conns := make([]io.Closer, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	for _, ln := range listeners {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) dispatch(ctx context.Context, frame []byte) Response {
	var req Request
	if err := json.Unmarshal(frame, &req); err != nil {
		return errorResponse(0, "invalid_request", err.Error())
	}
	if req.TraceID != "" {
		ctx = WithTraceID(ctx, req.TraceID)
	}

	var (
		res any
		err error
	)
	switch req.Method {
	case MethodHealth:
		var p HealthRequest
		if len(req.Params) > 0 {
			if err = json.Unmarshal(req.Params, &p); err != nil {
				return errorResponse(req.ID, "invalid_request", err.Error())
			}
		}
		res, err = s.handler.Health(ctx, p)
	case MethodBootstrap:
		var p BootstrapRequest
		if len(req.Params) > 0 {
			if err = json.Unmarshal(req.Params, &p); err != nil {
				return errorResponse(req.ID, "invalid_request", err.Error())
			}
		}
		res, err = s.handler.Bootstrap(ctx, p)
	case MethodExec:
		var p ExecRequest
		if len(req.Params) > 0 {
			if err = json.Unmarshal(req.Params, &p); err != nil {
				return errorResponse(req.ID, "invalid_request", err.Error())
			}
		}
		res, err = s.handler.Exec(ctx, p)
	case MethodFreeze:
		var p FreezeRequest
		if len(req.Params) > 0 {
			if err = json.Unmarshal(req.Params, &p); err != nil {
				return errorResponse(req.ID, "invalid_request", err.Error())
			}
		}
		res, err = s.handler.Freeze(ctx, p)
	case MethodThaw:
		var p ThawRequest
		if len(req.Params) > 0 {
			if err = json.Unmarshal(req.Params, &p); err != nil {
				return errorResponse(req.ID, "invalid_request", err.Error())
			}
		}
		res, err = s.handler.Thaw(ctx, p)
	default:
		return errorResponse(req.ID, "unknown_method", fmt.Sprintf("unknown method %q", req.Method))
	}

	if err != nil {
		code := "internal"
		if errors.Is(err, ErrUnsupported) {
			code = "unsupported"
		} else if errors.Is(err, ErrInvalidRequest) {
			code = "invalid_request"
		}
		return errorResponse(req.ID, code, err.Error())
	}

	raw, err := json.Marshal(res)
	if err != nil {
		return errorResponse(req.ID, "internal", err.Error())
	}
	return Response{
		ID:     req.ID,
		Result: raw,
	}
}

func errorResponse(id uint64, code, msg string) Response {
	return Response{
		ID: id,
		Error: &RPCError{
			Code:    code,
			Message: msg,
		},
	}
}
