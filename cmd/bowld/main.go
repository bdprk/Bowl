package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/volume"
)

type ServerGroup struct {
	unixPath        string
	unixListener    net.Listener
	tcpListener     net.Listener
	controlServer   *http.Server
	shutdownTimeout time.Duration

	ingressListener net.Listener
	ingressServer   *http.Server
	ingressProxy    *ingress.Proxy
	ingressTLS      bool

	adminUnixPath string
	adminListener net.Listener
	adminServer   *http.Server

	errCh chan error
	wg    sync.WaitGroup

	closeOnce sync.Once
}

func StartServers(cfg Config, handler http.Handler, ingressSrv *http.Server, ingressProxy *ingress.Proxy) (*ServerGroup, error) {
	return startServers(cfg, handler, ingressSrv, ingressProxy, nil, nil)
}

func startServers(cfg Config, handler http.Handler, ingressSrv *http.Server, ingressProxy *ingress.Proxy, adminHandler http.Handler, logger *slog.Logger) (*ServerGroup, error) {
	if handler == nil {
		return nil, errors.New("bowld: http handler must not be nil")
	}
	if cfg.UnixSocket == "" && cfg.ListenAddr == "" {
		return nil, errors.New("bowld: at least one of --unix-socket or --listen-addr must be set")
	}

	readHeaderTimeout := cfg.Server.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = config.DefaultServerReadHeaderTimeout
	}
	idleTimeout := cfg.Server.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = config.DefaultServerIdleTimeout
	}

	var errorLog *log.Logger
	if logger != nil {
		errorLog = slog.NewLogLogger(logger.Handler(), slog.LevelError)
	}
	if ingressSrv != nil && errorLog != nil {
		ingressSrv.ErrorLog = errorLog
	}

	sg := &ServerGroup{
		controlServer: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
			ErrorLog:          errorLog,
		},
		shutdownTimeout: shutdownTimeout(cfg),
		ingressServer:   ingressSrv,
		ingressProxy:    ingressProxy,
		errCh:           make(chan error, 4),
	}

	cleanup := func() {
		if sg.adminListener != nil {
			_ = sg.adminListener.Close()
			if sg.adminUnixPath != "" {
				_ = os.Remove(sg.adminUnixPath)
			}
		}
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

	if adminAddr := strings.TrimSpace(cfg.Observability.AdminAddr); adminAddr != "" && adminHandler != nil {
		if strings.HasPrefix(adminAddr, "unix://") {
			sockPath := strings.TrimPrefix(adminAddr, "unix://")
			if sockPath == "" {
				cleanup()
				return nil, errors.New("bowld: admin unix socket path must not be empty")
			}
			ln, err := listenUnixSocket(sockPath)
			if err != nil {
				cleanup()
				return nil, fmt.Errorf("bowld: listen admin %s: %w", adminAddr, err)
			}
			sg.adminUnixPath = sockPath
			sg.adminListener = ln
		} else {
			ln, err := net.Listen("tcp", adminAddr)
			if err != nil {
				cleanup()
				return nil, fmt.Errorf("bowld: listen admin %s: %w", adminAddr, err)
			}
			sg.adminListener = ln
		}
		sg.adminServer = &http.Server{
			Handler:           adminHandler,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
			ErrorLog:          errorLog,
		}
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
	if sg.adminListener != nil && sg.adminServer != nil {
		serve(sg.adminServer, sg.adminListener, "admin")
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

func (sg *ServerGroup) AdminAddr() string {
	if sg.adminListener == nil {
		return ""
	}
	return sg.adminListener.Addr().String()
}

func (sg *ServerGroup) Errors() <-chan error {
	return sg.errCh
}

func (sg *ServerGroup) Shutdown(ctx context.Context) error {
	var firstErr error
	sg.closeOnce.Do(func() {
		if ctx == nil {
			timeout := sg.shutdownTimeout
			if timeout <= 0 {
				timeout = config.DefaultServerShutdownTimeout
			}
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), timeout)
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
		if sg.adminServer != nil {
			if err := sg.adminServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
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
		if sg.adminUnixPath != "" {
			if err := os.Remove(sg.adminUnixPath); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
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
	cfg            Config
	logger         *slog.Logger
	pool           *pgxpool.Pool
	objStore       objectstore.Store
	volStore       volume.Store
	egressMgr      egress.Manager
	scheduler      *control.Scheduler
	sandboxMgr     *sandbox.Manager
	blockServer    vhostblk.Driver
	service        *control.Service
	metricsReg     *obs.Registry
	flightRecorder *obs.FlightRecorder
	servers        *ServerGroup
	ingressProxy   *ingress.Proxy
	driverName     string
	closeOnce      sync.Once
}

func NewApp(ctx context.Context, cfg Config) (*App, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}

	logger, err := obs.NewLogger(os.Stderr, cfg.Logging.Level, cfg.Logging.Format)
	if err != nil {
		return nil, fmt.Errorf("bowld: init logger: %w", err)
	}

	ociPlatform, err := parseOCIPlatform(cfg.OCI.DefaultPlatform)
	if err != nil {
		return nil, fmt.Errorf("bowld: invalid oci.default_platform %q: %w", cfg.OCI.DefaultPlatform, err)
	}

	drivers, err := resolveDrivers(cfg, logger)
	if err != nil {
		return nil, err
	}

	var egressMasterKey []byte
	if !cfg.Egress.Disabled {
		egressMasterKey, err = resolveEgressMasterKey(cfg, drivers.Name)
		if err != nil {
			if drivers.Isolator != nil {
				_ = drivers.Isolator.Close()
			}
			return nil, err
		}
	}

	tlsCfg, err := loadIngressTLSConfig(cfg)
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

	pool, err := pgxpool.New(ctx, cfg.Database.URL)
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
		cfg:         cfg,
		logger:      logger,
		pool:        pool,
		blockServer: drivers.BlockServer,
		driverName:  drivers.Name,
	}

	rollback := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout(cfg))
		defer cancel()
		_ = app.Close(shutdownCtx)
	}

	if cfg.Observability.FlightRecorderEnabled {
		fr := obs.NewFlightRecorder(obs.FlightRecorderOptions{
			MinAge:   cfg.Observability.FlightRecorderMinAge,
			MaxBytes: uint64(cfg.Observability.FlightRecorderMaxBytes),
		})
		if err := fr.Start(); err != nil {
			rollback()
			if drivers.Isolator != nil {
				_ = drivers.Isolator.Close()
			}
			return nil, fmt.Errorf("bowld: start flight recorder: %w", err)
		}
		app.flightRecorder = fr
	}

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir:       cfg.DataDir,
		MaxObjectSize: cfg.ObjectStore.MaxObjectSize,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init objectstore: %w", err)
	}
	app.objStore = objStore

	layerStore, err := layer.New(ctx, layer.Options{
		DB:            pool,
		Objects:       objStore,
		PackThreshold: cfg.Layer.PackThreshold,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init layer store: %w", err)
	}

	sched, err := control.NewScheduler(ctx, control.SchedulerOptions{
		DB:              pool,
		WorkerID:        cfg.Task.WorkerID,
		Concurrency:     cfg.Task.Concurrency,
		PollInterval:    cfg.Task.PollInterval,
		LeaseTTL:        cfg.Task.LeaseTTL,
		ReclaimInterval: cfg.Task.ReclaimInterval,
		BaseBackoff:     cfg.Task.BaseBackoff,
		MaxBackoff:      cfg.Task.MaxBackoff,
		Logger:          logger,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init task scheduler: %w", err)
	}
	app.scheduler = sched

	ociStore, err := oci.New(ctx, oci.Options{
		DB:              pool,
		Layers:          layerStore,
		DefaultPlatform: ociPlatform,
		Insecure:        cfg.OCI.Insecure,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init oci store: %w", err)
	}

	volStore, err := volume.New(ctx, volume.Options{
		DB:                    pool,
		Layers:                layerStore,
		Objects:               objStore,
		Outbox:                sched.VolumeOutbox(),
		BlockDataDir:          cfg.EffectiveVolumeBlockDataDir(),
		BlockDirectIO:         cfg.Volume.BlockDirectIO,
		MaxCachedImages:       cfg.Volume.MaxCachedImages,
		DefaultVolumeMaxBytes: cfg.Volume.DefaultMaxBytes,
		Logger:                logger,
		SlowBlockThreshold:    cfg.Observability.SlowBlockThreshold,
	})
	if err != nil {
		rollback()
		if drivers.Isolator != nil {
			_ = drivers.Isolator.Close()
		}
		return nil, fmt.Errorf("bowld: init volume store: %w", err)
	}
	app.volStore = volStore

	if !cfg.Egress.Disabled {
		egressMgr, err := egress.NewManager(ctx, egress.ManagerOptions{
			DB:          pool,
			MasterKey:   egressMasterKey,
			Isolator:    drivers.Isolator,
			DialTimeout: cfg.Egress.DialTimeout,
			Logger:      logger,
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
		DB:                     pool,
		Volumes:                volStore,
		Egress:                 app.egressMgr,
		Ingress:                routeStore,
		VMM:                    drivers.VMM,
		BlockServer:            drivers.BlockServer,
		Images:                 imageResolver,
		WorkDir:                cfg.EffectiveSandboxWorkDir(),
		LeaseTTL:               cfg.Sandbox.LeaseTTL,
		IngressRateBytesPerSec: cfg.Sandbox.IngressRateBytesPerSec,
		Logger:                 logger,
		TraceIDExtractor:       obs.TraceIDFromContext,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init sandbox manager: %w", err)
	}
	app.sandboxMgr = sandboxMgr

	if err := sched.Start(ctx, control.SchedulerTargets{
		Volumes: volStore,
	}); err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: start task scheduler: %w", err)
	}

	var (
		ingressProxy *ingress.Proxy
		ingressSrv   *http.Server
	)
	if cfg.Ingress.Addr != "" && cfg.Ingress.SandboxDomain != "" {
		ingressProxy, err = ingress.NewProxy(ingress.ServerOptions{
			SandboxDomain:          cfg.Ingress.SandboxDomain,
			Store:                  routeStore,
			Dialer:                 sandboxMgr.IngressDialer(),
			AllowInsecureHTTP:      cfg.Ingress.AllowInsecure,
			ResponseHeaderTimeout:  cfg.Ingress.ResponseHeaderTimeout,
			IdleConnTimeout:        cfg.Ingress.IdleConnTimeout,
			MaxResponseHeaderBytes: cfg.Ingress.MaxResponseHeaderBytes,
			Logger:                 logger,
		})
		if err != nil {
			rollback()
			return nil, fmt.Errorf("bowld: init ingress proxy: %w", err)
		}
		ingressSrv = ingress.NewHTTPServer(cfg.Ingress.Addr, ingressProxy, tlsCfg)
		app.ingressProxy = ingressProxy
	}

	svc, err := control.New(control.Options{
		DB:                pool,
		Images:            ociStore,
		Volumes:           volStore,
		Sandboxes:         sandboxMgr,
		Egress:            app.egressMgr,
		Scheduler:         sched,
		SandboxDomain:     cfg.Ingress.SandboxDomain,
		IngressScheme:     ingressScheme(cfg),
		DriverName:        drivers.Name,
		Logger:            logger,
		SlowFUSEThreshold: cfg.Observability.SlowFUSEThreshold,
	})
	if err != nil {
		rollback()
		return nil, fmt.Errorf("bowld: init control service: %w", err)
	}
	app.service = svc

	app.metricsReg = newMetricsRegistry(app)
	var adminHandler http.Handler
	if strings.TrimSpace(cfg.Observability.AdminAddr) != "" {
		adminHandler = newAdminHandler(app.metricsReg, app.flightRecorder)
	}

	servers, err := startServers(cfg, control.NewHTTPHandler(svc), ingressSrv, ingressProxy, adminHandler, logger)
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

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout(a.cfg))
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
			ctx, cancel = context.WithTimeout(context.Background(), shutdownTimeout(a.cfg))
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
		if a.scheduler != nil {
			record(a.scheduler.Close(ctx))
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
		if a.flightRecorder != nil {
			a.flightRecorder.Stop()
		}
	})
	return firstErr
}

func Run(ctx context.Context, cfg Config) error {
	app, err := NewApp(ctx, cfg)
	if err != nil {
		return err
	}
	app.logger.Info("bowld.started",
		"driver", app.driverName,
		"unix", app.servers.UnixSocketPath(),
		"tcp", app.servers.TCPAddr(),
		"ingress", app.servers.IngressAddr(),
		"admin", app.servers.AdminAddr(),
		"domain", cfg.Ingress.SandboxDomain,
		"egress", app.egressMgr != nil,
		"flight_recorder", app.flightRecorder != nil,
	)
	return app.Run(ctx)
}

func runMain(args []string, lookupEnv func(string) (string, bool), stdout, stderr io.Writer, runFn func(context.Context, Config) error) int {
	return runMainWithSearchPaths(args, lookupEnv, nil, stdout, stderr, runFn)
}

func runMainWithSearchPaths(args []string, lookupEnv func(string) (string, bool), searchPaths []string, stdout, stderr io.Writer, runFn func(context.Context, Config) error) int {
	cfg, err := parseConfigWithOptions(args, lookupEnv, parseOptions{
		searchPaths: searchPaths,
		usageOut:    stdout,
	})
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "%v\n", err)
		return 2
	}
	if err := validateConfig(cfg); err != nil {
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
	os.Exit(runMainWithSearchPaths(os.Args[1:], os.LookupEnv, config.DefaultSearchPaths(os.LookupEnv), os.Stdout, os.Stderr, Run))
}
