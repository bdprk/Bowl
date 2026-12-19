package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/task"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	defaultShutdownTimeout = 15 * time.Second
	httpReadHeaderTimeout  = 10 * time.Second
	httpIdleTimeout        = 60 * time.Second
)

type ServerGroup struct {
	unixPath      string
	unixListener  net.Listener
	tcpListener   net.Listener
	controlServer *http.Server

	ingressListener net.Listener
	ingressServer   *http.Server
	ingressProxy    *ingress.Proxy
	ingressTLS      bool

	errCh chan error
	wg    sync.WaitGroup

	closeOnce sync.Once
}

func StartServers(cfg Config, handler http.Handler, ingressSrv *http.Server, ingressProxy *ingress.Proxy) (*ServerGroup, error) {
	if handler == nil {
		return nil, errors.New("bowld: http handler must not be nil")
	}
	if cfg.UnixSocket == "" && cfg.ListenAddr == "" {
		return nil, errors.New("bowld: at least one of --unix-socket or --listen-addr must be set")
	}

	sg := &ServerGroup{
		controlServer: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: httpReadHeaderTimeout,
			IdleTimeout:       httpIdleTimeout,
		},
		ingressServer: ingressSrv,
		ingressProxy:  ingressProxy,
		errCh:         make(chan error, 3),
	}

	cleanup := func() {
		if sg.ingressListener != nil {
			_ = sg.ingressListener.Close()
		}
		if sg.tcpListener != nil {
			_ = sg.tcpListener.Close()
		}
		if sg.unixListener != nil {
			_ = sg.unixListener.Close()
			if sg.unixPath != "" {
				_ = os.Remove(sg.unixPath)
			}
		}
	}

	if cfg.UnixSocket != "" {
		ln, err := listenUnixSocket(cfg.UnixSocket)
		if err != nil {
			cleanup()
			return nil, err
		}
		sg.unixPath = cfg.UnixSocket
		sg.unixListener = ln
	}

	if cfg.ListenAddr != "" {
		ln, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("bowld: listen tcp %s: %w", cfg.ListenAddr, err)
		}
		sg.tcpListener = ln
	}

	if ingressSrv != nil {
		ln, err := net.Listen("tcp", ingressSrv.Addr)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("bowld: listen ingress %s: %w", ingressSrv.Addr, err)
		}
		if ingressSrv.TLSConfig != nil {
			ln = tls.NewListener(ln, ingressSrv.TLSConfig)
			sg.ingressTLS = true
		}
		sg.ingressListener = ln
	}

	serve := func(srv *http.Server, ln net.Listener, label string) {
		sg.wg.Add(1)
		go func() {
			defer sg.wg.Done()
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				sg.errCh <- fmt.Errorf("bowld: %s server error: %w", label, err)
			}
		}()
	}

	if sg.unixListener != nil {
		serve(sg.controlServer, sg.unixListener, "unix")
	}
	if sg.tcpListener != nil {
		serve(sg.controlServer, sg.tcpListener, "tcp")
	}
	if sg.ingressListener != nil && sg.ingressServer != nil {
		serve(sg.ingressServer, sg.ingressListener, "ingress")
	}

	return sg, nil
}

func (sg *ServerGroup) UnixSocketPath() string {
	return sg.unixPath
}

func (sg *ServerGroup) TCPAddr() string {
	if sg.tcpListener == nil {
		return ""
	}
	return sg.tcpListener.Addr().String()
}

func (sg *ServerGroup) IngressAddr() string {
	if sg.ingressListener == nil {
		return ""
	}
	return sg.ingressListener.Addr().String()
}

func (sg *ServerGroup) Errors() <-chan error {
	return sg.errCh
}

func (sg *ServerGroup) Shutdown(ctx context.Context) error {
	var firstErr error
	sg.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), defaultShutdownTimeout)
			defer cancel()
		}
		if sg.controlServer != nil {
			if err := sg.controlServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				firstErr = err
			}
		}
		if sg.ingressServer != nil {
			if err := sg.ingressServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
				firstErr = err
			}
		}
		if sg.ingressProxy != nil {
			sg.ingressProxy.Close()
		}
		sg.wg.Wait()
		if sg.unixPath != "" {
			if err := os.Remove(sg.unixPath); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

func listenUnixSocket(socketPath string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o755); err != nil {
		return nil, fmt.Errorf("bowld: create unix socket dir: %w", err)
	}
	if fi, err := os.Lstat(socketPath); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("bowld: unix socket path %q exists and is not a socket", socketPath)
		}
		if err := os.Remove(socketPath); err != nil {
			return nil, fmt.Errorf("bowld: remove stale unix socket %q: %w", socketPath, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("bowld: stat unix socket %q: %w", socketPath, err)
	}

	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("bowld: listen unix %q: %w", socketPath, err)
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("bowld: chmod unix socket %q: %w", socketPath, err)
	}
	return ln, nil
}

type App struct {
	cfg          Config
	pool         *pgxpool.Pool
	volStore     volume.Store
	egressMgr    egress.Manager
	runner       *task.Runner
	sandboxMgr   *sandbox.Manager
	service      *control.Service
	servers      *ServerGroup
	ingressProxy *ingress.Proxy
	driverName   string
	closeOnce    sync.Once
}

func NewApp(ctx context.Context, cfg Config) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	drivers, err := resolveDrivers(cfg)
	if err != nil {
		return nil, err
	}

	var egressMasterKey []byte
	if !cfg.DisableEgress {
		egressMasterKey, err = resolveEgressMasterKey(cfg, drivers.Name)
		if err != nil {
			if drivers.Isolator != nil {
				_ = drivers.Isolator.Close()
			}
			return nil, err
		}
	}

	tlsCfg, err := cfg.loadIngressTLSConfig()
	if err != nil {
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, err
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: create data dir: %w", err)
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: ping postgres: %w", err)
	}

	app := &App{
		cfg:        cfg,
		pool:       pool,
		driverName: drivers.Name,
	}

	rollback := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		_ = app.Close(shutdownCtx)
	}

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: cfg.DataDir,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init objectstore: %w", err)
	}

	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objStore,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init layer store: %w", err)
	}

	taskStore, err := task.New(ctx, task.Options{
		DB: pool,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init task store: %w", err)
	}

	ociStore, err := oci.New(ctx, oci.Options{
		DB:     pool,
		Layers: layerStore,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init oci store: %w", err)
	}

	volStore, err := volume.New(ctx, volume.Options{
		DB:           pool,
		Layers:       layerStore,
		Objects:      objStore,
		Tasks:        taskStore,
		BlockDataDir: filepath.Join(cfg.DataDir, "blocks"),
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init volume store: %w", err)
	}
	app.volStore = volStore

	if !cfg.DisableEgress {
		egressMgr, err := egress.NewManager(ctx, egress.ManagerOptions{
			DB:        pool,
			MasterKey: egressMasterKey,
			Isolator:  drivers.Isolator,
		})
		if err != nil {
			rollback()
			if drivers.Isolator != nil {
				_ = drivers.Isolator.Close()
			}
			return nil, fmt.Errorf("bowld: init egress manager: %w", err)
		}
		app.egressMgr = egressMgr
	}

	routeStore := ingress.NewMemoryRouteStore()

	imageResolver := sandbox.ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
		img, err := ociStore.Pull(ctx, imageRef, oci.PullOptions{
			Policy: oci.PullIfNotPresent,
		})
		if err != nil {
			return volume.RootfsSource{}, err
		}
		return volume.RootfsSource{
			ImageRef:    imageRef,
			BaseLayerID: img.LayerID,
			BaseUsage: volume.Usage{
				Bytes: img.Usage.Bytes,
				Files: img.Usage.Files,
			},
		}, nil
	})

	sandboxMgr, err := sandbox.NewManager(sandbox.Options{
		DB:          pool,
		Volumes:     volStore,
		Egress:      app.egressMgr,
		Ingress:     routeStore,
		VMM:         drivers.VMM,
		BlockServer: drivers.BlockServer,
		Images:      imageResolver,
		WorkDir:     cfg.DataDir,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init sandbox manager: %w", err)
	}
	app.sandboxMgr = sandboxMgr

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:          pool,
		Concurrency: cfg.TaskConcurrency,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init task runner: %w", err)
	}
	if err := volume.RegisterTaskHandlers(runner, volStore); err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: register volume task handlers: %w", err)
	}
	if err := runner.Start(ctx); err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: start task runner: %w", err)
	}
	app.runner = runner

	var (
		ingressProxy *ingress.Proxy
		ingressSrv   *http.Server
	)
	if cfg.IngressAddr != "" && cfg.SandboxDomain != "" {
		ingressProxy, err = ingress.NewProxy(ingress.ServerOptions{
			SandboxDomain:     cfg.SandboxDomain,
			Store:             routeStore,
			Dialer:            sandboxMgr.IngressDialer(),
			AllowInsecureHTTP: cfg.IngressAllowInsecure,
		})
		if err != nil {
			rollback()
			return nil, fmt.Errorf("bowld: init ingress proxy: %w", err)
		}
		ingressSrv = ingress.NewHTTPServer(cfg.IngressAddr, ingressProxy, tlsCfg)
		app.ingressProxy = ingressProxy
	}

	svc, err := control.New(control.Options{
		DB:            pool,
		Images:        ociStore,
		Volumes:       volStore,
		Sandboxes:     sandboxMgr,
		Egress:        app.egressMgr,
		Tasks:         taskStore,
		SandboxDomain: cfg.SandboxDomain,
		IngressScheme: cfg.ingressScheme(),
		DriverName:    drivers.Name,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init control service: %w", err)
	}
	app.service = svc

	servers, err := StartServers(cfg, control.NewHTTPHandler(svc), ingressSrv, ingressProxy)
	if err != nil {
		rollback()
		return nil, err
	}
	app.servers = servers

	return app, nil
}

func (a *App) Servers() *ServerGroup {
	return a.servers
}

func (a *App) Run(ctx context.Context) error {
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-a.servers.Errors():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	defer cancel()
	closeErr := a.Close(shutdownCtx)
	if serveErr != nil {
		return serveErr
	}
	return closeErr
}

func (a *App) Close(ctx context.Context) error {
	var firstErr error
	record := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	a.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), defaultShutdownTimeout)
			defer cancel()
		}
		if a.servers != nil {
			record(a.servers.Shutdown(ctx))
		} else if a.ingressProxy != nil {
			a.ingressProxy.Close()
		}
		if a.sandboxMgr != nil {
			record(a.sandboxMgr.Close())
		}
		if a.runner != nil {
			record(a.runner.Stop(ctx))
		}
		if a.egressMgr != nil {
			record(a.egressMgr.Close())
		}
		if a.volStore != nil {
			record(a.volStore.Close())
		}
		if a.pool != nil {
			a.pool.Close()
		}
	})
	return firstErr
}

func Run(ctx context.Context, cfg Config) error {
	app, err := NewApp(ctx, cfg)
	if err != nil {
		return err
	}
	log.Printf(
		"bowld started (driver=%s unix=%q tcp=%q ingress=%q domain=%q egress=%t)",
		app.driverName,
		app.servers.UnixSocketPath(),
		app.servers.TCPAddr(),
		app.servers.IngressAddr(),
		cfg.SandboxDomain,
		app.egressMgr != nil,
	)
	return app.Run(ctx)
}

func runMain(args []string, lookupEnv func(string) (string, bool), stdout, stderr io.Writer, runFn func(context.Context, Config) error) int {
	cfg, err := parseConfigWithUsage(args, lookupEnv, stdout)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "%v\n", err)
		return 2
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(stderr, "%v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := runFn(ctx, cfg); err != nil {
		fmt.Fprintf(stderr, "%v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(runMain(os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr, Run))
}
