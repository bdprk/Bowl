package agentproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type DialFunc func(ctx context.Context) (io.ReadWriteCloser, error)

const maxHandshakeLineBytes = 256

func HandshakeFirecrackerVsock(ctx context.Context, conn net.Conn, port uint32) error {
	if ctx == nil {
		return ErrNilContext
	}
	if conn == nil {
		return ErrInvalidRequest
	}
	if port == 0 {
		port = DefaultPort
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	stopWatch := watchConnContext(ctx, conn)
	defer func() {
		stopWatch()
		_ = conn.SetDeadline(time.Time{})
	}()

	cmd := fmt.Sprintf("CONNECT %d\n", port)
	if err := writeFull(conn, []byte(cmd)); err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("%w: write connect: %v", ErrHandshakeFailed, err)
	}

	line, err := readLineExact(conn, maxHandshakeLineBytes)
	if err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("%w: read response: %v", ErrHandshakeFailed, err)
	}

	trimmed := strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(trimmed, "OK ") || len(trimmed) <= 3 {
		return fmt.Errorf("%w: unexpected response %q", ErrHandshakeFailed, trimmed)
	}
	return nil
}

func DialFirecrackerVsock(ctx context.Context, udsPath string, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if udsPath == "" {
		return nil, fmt.Errorf("%w: empty vsock uds path", ErrInvalidRequest)
	}
	if port == 0 {
		port = DefaultPort
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", udsPath)
	if err != nil {
		return nil, err
	}
	if err := HandshakeFirecrackerVsock(ctx, conn, port); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func readLineExact(r io.Reader, limit int) (string, error) {
	var (
		buf [1]byte
		out []byte
	)
	for len(out) < limit {
		n, err := r.Read(buf[:])
		if n > 0 {
			out = append(out, buf[0])
			if buf[0] == '\n' {
				return string(out), nil
			}
		}
		if err != nil {
			return string(out), err
		}
	}
	return string(out), fmt.Errorf("handshake line exceeds %d bytes", limit)
}

type deadlineSetter interface {
	SetDeadline(time.Time) error
}

func watchConnContext(ctx context.Context, conn any) func() {
	ds, ok := conn.(deadlineSetter)
	if !ok {
		return func() {}
	}
	if dl, has := ctx.Deadline(); has {
		_ = ds.SetDeadline(dl)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-ctx.Done():
			_ = ds.SetDeadline(time.Now())
		case <-done:
		}
	}()
	return func() {
		close(done)
		wg.Wait()
	}
}

type Client struct {
	dial             DialFunc
	traceIDExtractor func(context.Context) string

	mu     sync.Mutex
	conn   io.ReadWriteCloser
	closed bool

	nextID atomic.Uint64
}

func (c *Client) SetTraceIDExtractor(fn func(context.Context) string) {
	c.mu.Lock()
	c.traceIDExtractor = fn
	c.mu.Unlock()
}

func NewClient(conn io.ReadWriteCloser) *Client {
	return &Client{
		conn: conn,
	}
}

func NewDialClient(dial DialFunc) *Client {
	return &Client{
		dial: dial,
	}
}

func NewFirecrackerVsockClient(udsPath string, port uint32) *Client {
	if port == 0 {
		port = DefaultPort
	}
	return NewDialClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return DialFirecrackerVsock(ctx, udsPath, port)
	})
}

func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *Client) Health(ctx context.Context) (HealthResponse, error) {
	var resp HealthResponse
	err := c.Call(ctx, MethodHealth, HealthRequest{}, &resp)
	return resp, err
}

func (c *Client) Bootstrap(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error) {
	var resp BootstrapResponse
	err := c.Call(ctx, MethodBootstrap, req, &resp)
	return resp, err
}

func (c *Client) WaitReady(ctx context.Context, pollInterval time.Duration) (HealthResponse, error) {
	if ctx == nil {
		return HealthResponse{}, ErrNilContext
	}
	if pollInterval <= 0 {
		pollInterval = 25 * time.Millisecond
	}
	var lastErr error
	for {
		resp, err := c.Health(ctx)
		if err == nil && resp.Ready {
			return resp, nil
		}
		if err != nil {
			lastErr = err
		}
		if ctx.Err() != nil {
			if lastErr != nil {
				return HealthResponse{}, fmt.Errorf("%w: last error: %v", ctx.Err(), lastErr)
			}
			return HealthResponse{}, ctx.Err()
		}
		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			if lastErr != nil {
				return HealthResponse{}, fmt.Errorf("%w: last error: %v", ctx.Err(), lastErr)
			}
			return HealthResponse{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) Exec(ctx context.Context, req ExecRequest) (ExecResponse, error) {
	if req.Command == "" {
		return ExecResponse{}, fmt.Errorf("%w: empty command", ErrInvalidRequest)
	}
	var resp ExecResponse
	err := c.Call(ctx, MethodExec, req, &resp)
	return resp, err
}

func (c *Client) Freeze(ctx context.Context, mountPath string) (FreezeResponse, error) {
	if mountPath == "" {
		mountPath = "/"
	}
	var resp FreezeResponse
	err := c.Call(ctx, MethodFreeze, FreezeRequest{MountPath: mountPath}, &resp)
	return resp, err
}

func (c *Client) Thaw(ctx context.Context, mountPath string) (ThawResponse, error) {
	if mountPath == "" {
		mountPath = "/"
	}
	var resp ThawResponse
	err := c.Call(ctx, MethodThaw, ThawRequest{MountPath: mountPath}, &resp)
	return resp, err
}

func (c *Client) Call(ctx context.Context, method Method, reqPayload any, respPayload any) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var params json.RawMessage
	if reqPayload != nil {
		raw, err := json.Marshal(reqPayload)
		if err != nil {
			return err
		}
		params = raw
	}

	reqID := c.nextID.Add(1)
	traceID := TraceIDFromContext(ctx)
	if traceID == "" {
		c.mu.Lock()
		extract := c.traceIDExtractor
		c.mu.Unlock()
		if extract != nil {
			traceID = extract(ctx)
		}
	}
	rawReq, err := json.Marshal(Request{
		ID:      reqID,
		Method:  method,
		TraceID: traceID,
		Params:  params,
	})
	if err != nil {
		return err
	}

	if c.dial != nil {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return ErrClosed
		}
		conn, err := c.dial(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		return roundTrip(ctx, conn, reqID, rawReq, respPayload)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return ErrClosed
	}
	err = roundTrip(ctx, c.conn, reqID, rawReq, respPayload)
	if err != nil && (ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded)) {
		_ = c.conn.Close()
		c.conn = nil
	}
	return err
}

func contextDeadlineOrErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if _, has := ctx.Deadline(); has {
			return context.DeadlineExceeded
		}
	}
	return nil
}

func roundTrip(ctx context.Context, conn io.ReadWriteCloser, reqID uint64, rawReq []byte, respPayload any) error {
	stopWatch := watchConnContext(ctx, conn)
	defer func() {
		stopWatch()
		if ds, ok := conn.(deadlineSetter); ok {
			_ = ds.SetDeadline(time.Time{})
		}
	}()

	if err := WriteFrame(conn, rawReq); err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	rawResp, err := ReadFrame(conn)
	if err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	var resp Response
	if err := json.Unmarshal(rawResp, &resp); err != nil {
		return err
	}
	if resp.ID != 0 && resp.ID != reqID {
		return fmt.Errorf("%w: response id %d != request id %d", ErrInvalidRequest, resp.ID, reqID)
	}
	if resp.Error != nil {
		if resp.Error.Code == "unsupported" {
			return fmt.Errorf("%w: %s", ErrUnsupported, resp.Error.Message)
		}
		if resp.Error.Code == "invalid_request" {
			return fmt.Errorf("%w: %s", ErrInvalidRequest, resp.Error.Message)
		}
		return resp.Error
	}
	if respPayload != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, respPayload); err != nil {
			return err
		}
	}
	return nil
}

func IsRPCError(err error) bool {
	var rpcErr *RPCError
	return errors.As(err, &rpcErr)
}
