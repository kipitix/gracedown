package gracedown

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Standard exit codes based on sysexits.h
const (
	ExitSuccess = 0 // successful exit
	ExitFailure = 1 // general error (catchall)

	// sysexits.h codes (range 64–78)
	ExitUsage        = 64 // command line usage error (invalid arguments, etc.)
	ExitDataErr      = 65 // data format error (invalid format, incorrect data)
	ExitNoInput      = 66 // input file does not exist or is unreadable
	ExitNoUser       = 67 // specified user does not exist
	ExitNoHost       = 68 // specified host does not exist
	ExitUnavailable  = 69 // service unavailable (e.g. cannot connect to database)
	ExitSoftware     = 70 // internal software error (logic bug)
	ExitOSErr        = 71 // OS error (cannot create file, out of memory, etc.)
	ExitOSFile       = 72 // critical OS file error (corrupted file, bad header)
	ExitCannotCreate = 73 // cannot create output file
	ExitIOErr        = 74 // I/O error
	ExitTempFail     = 75 // temporary failure (retry later)
	ExitProtocol     = 76 // remote protocol error
	ExitNoPerm       = 77 // insufficient permissions
	ExitConfig       = 78 // configuration error
)

// Non-standard but widely used exit codes
const (
	ExitInterrupted = 130 // interrupted by Ctrl+C (SIGINT)
)

// Logger is a minimal logging interface
type Logger interface {
	Println(v ...any)
}

// defaultLogger is used when no custom logger is provided
type defaultLogger struct{}

func (l defaultLogger) Println(v ...any) {
	fmt.Println(v...)
}

// Layer represents a DDD application layer
type Layer int

const (
	// InterfaceLayer — HTTP, gRPC, request handlers (stopped first)
	InterfaceLayer Layer = iota
	// InfrastructureLayer — databases, caches, queues, external APIs (stopped after InterfaceLayer)
	InfrastructureLayer
)

func (l Layer) String() string {
	switch l {
	case InterfaceLayer:
		return "Interface"
	case InfrastructureLayer:
		return "Infrastructure"
	default:
		return ""
	}
}

// Hook represents a component shutdown callback
type Hook struct {
	Name     string
	Layer    Layer
	Timeout  time.Duration
	Shutdown func(ctx context.Context) error
}

// Manager orchestrates graceful shutdown of all registered components
type Manager struct {
	hooks         []Hook
	mu            sync.Mutex
	logger        Logger
	globalTimeout time.Duration
	signals       []os.Signal
}

// Option is a functional option for Manager
type Option func(*Manager)

// WithLogger sets a custom logger
func WithLogger(logger Logger) Option {
	return func(m *Manager) {
		m.logger = logger
	}
}

// WithGlobalTimeout sets the global timeout for the entire shutdown process
func WithGlobalTimeout(timeout time.Duration) Option {
	return func(m *Manager) {
		m.globalTimeout = timeout
	}
}

// WithSignals sets the OS signals that trigger shutdown
func WithSignals(signals ...os.Signal) Option {
	return func(m *Manager) {
		m.signals = signals
	}
}

// NewManager creates a new Manager with the provided options
func NewManager(opts ...Option) *Manager {
	m := &Manager{
		hooks:         make([]Hook, 0),
		logger:        defaultLogger{},
		globalTimeout: 30 * time.Second,
		signals:       []os.Signal{syscall.SIGINT, syscall.SIGTERM},
	}

	for _, opt := range opts {
		opt(m)
	}

	return m
}

// RegisterInterface registers an interface-layer component (stopped first)
func (m *Manager) RegisterInterface(name string, timeout time.Duration, shutdown func(ctx context.Context) error) {
	m.register(name, InterfaceLayer, timeout, shutdown)
}

// RegisterInfrastructure registers an infrastructure-layer component (stopped after interface layer)
func (m *Manager) RegisterInfrastructure(name string, timeout time.Duration, shutdown func(ctx context.Context) error) {
	m.register(name, InfrastructureLayer, timeout, shutdown)
}

// register appends a new component hook to the manager
func (m *Manager) register(name string, layer Layer, timeout time.Duration, shutdown func(ctx context.Context) error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.hooks = append(m.hooks, Hook{
		Name:     name,
		Layer:    layer,
		Timeout:  timeout,
		Shutdown: shutdown,
	})
}

// WaitForSignalAndShutdown blocks until a configured OS signal is received, then performs
// graceful shutdown. All errors are joined via errors.Join. Calls os.Exit when done.
func (m *Manager) WaitForSignalAndShutdown() {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, m.signals...)
	<-quit

	m.logger.Println("🚦 Received shutdown signal, starting graceful shutdown...")

	ctx, cancel := context.WithTimeout(context.Background(), m.globalTimeout)
	defer cancel()

	if err := m.shutdown(ctx); err != nil {
		m.logger.Println(fmt.Sprintf("❌ Shutdown error: %v", err))
		os.Exit(1)
	}

	m.logger.Println("✅ All components stopped gracefully")
	os.Exit(0)
}

func (m *Manager) EmergencyShutdown(occurredError error, exitCode int) {
	m.logger.Println(fmt.Sprintf("🚑 Received error: %v, emergency graceful shutdown...", occurredError))

	ctx, cancel := context.WithTimeout(context.Background(), m.globalTimeout)
	defer cancel()

	if err := m.shutdown(ctx); err != nil {
		m.logger.Println(fmt.Sprintf("❌ Shutdown error: %v", err))
		os.Exit(ExitFailure)
	}

	m.logger.Println("✅ All registered components stopped gracefully")
	os.Exit(ExitSuccess)
}

// shutdown stops all components in the correct order (Interface → Infrastructure)
func (m *Manager) shutdown(ctx context.Context) error {
	// Stop interface layer first
	interfaceErr := m.shutdownLayer(ctx, InterfaceLayer)
	// Then stop infrastructure layer
	InfrastructureErr := m.shutdownLayer(ctx, InfrastructureLayer)
	// Return joined errors
	return errors.Join(interfaceErr, InfrastructureErr)
}

func (m *Manager) shutdownLayer(ctx context.Context, layer Layer) error {
	// Filter hooks for the specified layer
	var hooks []Hook
	for _, h := range m.hooks {
		if h.Layer == layer {
			hooks = append(hooks, h)
		}
	}

	if len(hooks) == 0 {
		m.logger.Println(fmt.Sprintf("📭 No %s layer components to stop", layer))
		return nil
	}

	m.logger.Println(fmt.Sprintf("🔄 Stopping %s layer (%d components)...", layer, len(hooks)))

	var wg sync.WaitGroup
	errChan := make(chan error, len(hooks))

	for _, hook := range hooks {
		wg.Add(1)
		go func(h Hook) {
			defer wg.Done()

			// Create a per-component timeout context
			shutdownCtx, cancel := context.WithTimeout(ctx, h.Timeout)
			defer cancel()

			m.logger.Println(fmt.Sprintf("  ⏹️  Stopping %s...", h.Name))
			start := time.Now()

			if err := h.Shutdown(shutdownCtx); err != nil {
				errChan <- err
				m.logger.Println(fmt.Sprintf("  ⚠️  %s shutdown error: %v", h.Name, err))
			} else {
				m.logger.Println(fmt.Sprintf("  ✅ %s stopped in %v", h.Name, time.Since(start)))
			}
		}(hook)
	}

	wg.Wait()
	close(errChan)

	// Collect all layer errors
	var layerErrors []error
	for err := range errChan {
		layerErrors = append(layerErrors, err)
	}

	if len(layerErrors) > 0 {
		m.logger.Println(fmt.Sprintf("⚠️ %s layer completed with %d errors", layer, len(layerErrors)))
		return errors.Join(layerErrors...)
	}

	m.logger.Println(fmt.Sprintf("✅ %s layer stopped successfully", layer))
	return nil
}
