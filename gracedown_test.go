package gracedown

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// mockLogger implements Logger interface for testing
type mockLogger struct {
	mu       sync.Mutex
	messages []string
}

func (m *mockLogger) Println(v ...any) {
	if len(v) > 0 {
		if s, ok := v[0].(string); ok {
			m.mu.Lock()
			m.messages = append(m.messages, s)
			m.mu.Unlock()
		}
	}
}

// TestNewManager tests manager creation with different options
func TestNewManager(t *testing.T) {
	tests := []struct {
		name    string
		opts    []Option
		checkFn func(*testing.T, *Manager)
	}{
		{
			name: "default manager",
			opts: nil,
			checkFn: func(t *testing.T, m *Manager) {
				if m.globalTimeout != 30*time.Second {
					t.Errorf("expected globalTimeout 30s, got %v", m.globalTimeout)
				}
				if len(m.signals) != 2 {
					t.Errorf("expected 2 default signals, got %d", len(m.signals))
				}
				if len(m.hooks) != 0 {
					t.Errorf("expected 0 hooks, got %d", len(m.hooks))
				}
				if _, ok := m.logger.(defaultLogger); !ok {
					t.Error("expected defaultLogger")
				}
			},
		},
		{
			name: "with custom logger",
			opts: []Option{WithLogger(&mockLogger{})},
			checkFn: func(t *testing.T, m *Manager) {
				if _, ok := m.logger.(*mockLogger); !ok {
					t.Error("expected mockLogger")
				}
			},
		},
		{
			name: "with custom timeout",
			opts: []Option{WithGlobalTimeout(10 * time.Second)},
			checkFn: func(t *testing.T, m *Manager) {
				if m.globalTimeout != 10*time.Second {
					t.Errorf("expected globalTimeout 10s, got %v", m.globalTimeout)
				}
			},
		},
		{
			name: "with custom signals",
			opts: []Option{WithSignals(syscall.SIGUSR1, syscall.SIGUSR2)},
			checkFn: func(t *testing.T, m *Manager) {
				if len(m.signals) != 2 {
					t.Errorf("expected 2 signals, got %d", len(m.signals))
				}
				if m.signals[0] != syscall.SIGUSR1 || m.signals[1] != syscall.SIGUSR2 {
					t.Error("unexpected signals configured")
				}
			},
		},
		{
			name: "multiple options",
			opts: []Option{
				WithLogger(&mockLogger{}),
				WithGlobalTimeout(15 * time.Second),
				WithSignals(syscall.SIGINT),
			},
			checkFn: func(t *testing.T, m *Manager) {
				if m.globalTimeout != 15*time.Second {
					t.Errorf("expected globalTimeout 15s, got %v", m.globalTimeout)
				}
				if len(m.signals) != 1 {
					t.Errorf("expected 1 signal, got %d", len(m.signals))
				}
				if _, ok := m.logger.(*mockLogger); !ok {
					t.Error("expected mockLogger")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewManager(tt.opts...)
			tt.checkFn(t, m)
		})
	}
}

// TestRegisterInterface tests interface layer registration
func TestRegisterInterface(t *testing.T) {
	m := NewManager()
	shutdownCalled := false
	shutdown := func(ctx context.Context) error {
		shutdownCalled = true
		return nil
	}

	m.RegisterInterface("http-server", 5*time.Second, shutdown)

	if len(m.hooks) != 1 {
		t.Fatalf("expected 1 hook, got %d", len(m.hooks))
	}

	hook := m.hooks[0]
	if hook.Name != "http-server" {
		t.Errorf("expected name 'http-server', got %s", hook.Name)
	}
	if hook.Layer != InterfaceLayer {
		t.Errorf("expected InterfaceLayer, got %v", hook.Layer)
	}
	if hook.Timeout != 5*time.Second {
		t.Errorf("expected timeout 5s, got %v", hook.Timeout)
	}

	hook.Shutdown(context.Background())
	if !shutdownCalled {
		t.Error("shutdown function was not called")
	}
}

// TestRegisterInfrastructure tests infrastructure layer registration
func TestRegisterInfrastructure(t *testing.T) {
	m := NewManager()
	shutdownCalled := false
	shutdown := func(ctx context.Context) error {
		shutdownCalled = true
		return nil
	}

	m.RegisterInfrastructure("database", 10*time.Second, shutdown)

	if len(m.hooks) != 1 {
		t.Fatalf("expected 1 hook, got %d", len(m.hooks))
	}

	hook := m.hooks[0]
	if hook.Name != "database" {
		t.Errorf("expected name 'database', got %s", hook.Name)
	}
	if hook.Layer != InfrastructureLayer {
		t.Errorf("expected InfrastructureLayer, got %v", hook.Layer)
	}
	if hook.Timeout != 10*time.Second {
		t.Errorf("expected timeout 10s, got %v", hook.Timeout)
	}

	hook.Shutdown(context.Background())
	if !shutdownCalled {
		t.Error("shutdown function was not called")
	}
}

// TestShutdownOrder tests that components are shutdown in correct order
func TestShutdownOrder(t *testing.T) {
	m := NewManager(WithLogger(&mockLogger{}))

	var mu sync.Mutex
	var shutdownOrder []string

	m.RegisterInterface("http", time.Second, func(ctx context.Context) error {
		mu.Lock()
		shutdownOrder = append(shutdownOrder, "http")
		mu.Unlock()
		return nil
	})

	m.RegisterInfrastructure("db", time.Second, func(ctx context.Context) error {
		mu.Lock()
		shutdownOrder = append(shutdownOrder, "db")
		mu.Unlock()
		return nil
	})

	m.RegisterInterface("grpc", time.Second, func(ctx context.Context) error {
		mu.Lock()
		shutdownOrder = append(shutdownOrder, "grpc")
		mu.Unlock()
		return nil
	})

	m.RegisterInfrastructure("cache", time.Second, func(ctx context.Context) error {
		mu.Lock()
		shutdownOrder = append(shutdownOrder, "cache")
		mu.Unlock()
		return nil
	})

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	if len(shutdownOrder) != 4 {
		t.Fatalf("expected 4 shutdown calls, got %d", len(shutdownOrder))
	}

	// Verify that no interface-layer component appears after an infrastructure-layer component.
	infraSeen := false
	for _, name := range shutdownOrder {
		if name == "db" || name == "cache" {
			infraSeen = true
		}
		if infraSeen && (name == "http" || name == "grpc") {
			t.Error("interface layer component appeared after infrastructure layer component")
		}
	}
}

// TestShutdownWithErrors tests error handling during shutdown
func TestShutdownWithErrors(t *testing.T) {
	m := NewManager(WithLogger(&mockLogger{}))

	expectedErr1 := errors.New("http shutdown error")
	expectedErr2 := errors.New("db shutdown error")

	m.RegisterInterface("http", time.Second, func(ctx context.Context) error {
		return expectedErr1
	})

	m.RegisterInfrastructure("db", time.Second, func(ctx context.Context) error {
		return expectedErr2
	})

	m.RegisterInterface("grpc", time.Second, func(ctx context.Context) error {
		return nil
	})

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err == nil {
		t.Fatal("expected error, got nil")
	}

	errStr := err.Error()
	if !strings.Contains(errStr, expectedErr1.Error()) || !strings.Contains(errStr, expectedErr2.Error()) {
		t.Errorf("expected errors to contain both sub-errors, got: %v", err)
	}
}

// TestShutdownWithTimeout tests context timeout handling
func TestShutdownWithTimeout(t *testing.T) {
	m := NewManager(WithLogger(&mockLogger{}))

	blocked := make(chan struct{})

	m.RegisterInterface("slow-component", 50*time.Millisecond, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-blocked:
			return nil
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := m.shutdown(ctx)
	close(blocked)

	if err == nil {
		t.Error("expected timeout error, got nil")
	}

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded error, got: %v", err)
	}
}

// TestShutdownEmptyLayers tests shutdown with no registered components
func TestShutdownEmptyLayers(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	mockLog.mu.Lock()
	msgCount := len(mockLog.messages)
	mockLog.mu.Unlock()

	if msgCount < 2 {
		t.Error("expected log messages for empty layers")
	}
}

// TestShutdownLayerSpecific tests shutdown of specific layers
func TestShutdownLayerSpecific(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	var interfaceShutdown, infraShutdown int32

	m.RegisterInterface("http", time.Second, func(ctx context.Context) error {
		atomic.AddInt32(&interfaceShutdown, 1)
		return nil
	})

	m.RegisterInfrastructure("db", time.Second, func(ctx context.Context) error {
		atomic.AddInt32(&infraShutdown, 1)
		return nil
	})

	ctx := context.Background()

	err := m.shutdownLayer(ctx, InterfaceLayer)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if atomic.LoadInt32(&interfaceShutdown) != 1 {
		t.Error("interface layer component not shutdown")
	}
	if atomic.LoadInt32(&infraShutdown) != 0 {
		t.Error("infrastructure layer component unexpectedly shutdown")
	}

	err = m.shutdownLayer(ctx, InfrastructureLayer)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if atomic.LoadInt32(&infraShutdown) != 1 {
		t.Error("infrastructure layer component not shutdown")
	}
}

// TestConcurrentRegistration tests thread-safe registration
func TestConcurrentRegistration(t *testing.T) {
	m := NewManager()

	done := make(chan bool)

	for i := 0; i < 10; i++ {
		go func(id int) {
			m.RegisterInterface("interface-"+string(rune(id)), time.Second, func(ctx context.Context) error {
				return nil
			})
			done <- true
		}(i)
	}

	for i := 0; i < 10; i++ {
		go func(id int) {
			m.RegisterInfrastructure("infra-"+string(rune(id)), time.Second, func(ctx context.Context) error {
				return nil
			})
			done <- true
		}(i)
	}

	for i := 0; i < 20; i++ {
		<-done
	}

	if len(m.hooks) != 20 {
		t.Errorf("expected 20 hooks, got %d", len(m.hooks))
	}
}

// TestDefaultLogger tests default logger implementation
func TestDefaultLogger(t *testing.T) {
	logger := defaultLogger{}

	logger.Println("test message")
	logger.Println("multiple", "arguments")
}

// TestLayerString tests Layer.String() method
func TestLayerString(t *testing.T) {
	tests := []struct {
		layer    Layer
		expected string
	}{
		{InterfaceLayer, "Interface"},
		{InfrastructureLayer, "Infrastructure"},
		{Layer(999), ""},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			result := tt.layer.String()
			if result != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, result)
			}
		})
	}
}

// TestEmergencyShutdown tests that EmergencyShutdown runs all hooks and returns nil on success
func TestEmergencyShutdown(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	var shutdownCalled bool
	m.RegisterInterface("test", time.Second, func(ctx context.Context) error {
		shutdownCalled = true
		return nil
	})

	err := m.EmergencyShutdown()

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !shutdownCalled {
		t.Error("shutdown was not called")
	}
}

// TestEmergencyShutdownReturnsShutdownError tests that EmergencyShutdown propagates hook errors
func TestEmergencyShutdownReturnsShutdownError(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	shutdownErr := errors.New("hook failed")
	m.RegisterInterface("test", time.Second, func(ctx context.Context) error {
		return shutdownErr
	})

	err := m.EmergencyShutdown()

	if !errors.Is(err, shutdownErr) {
		t.Errorf("expected shutdown error %v, got %v", shutdownErr, err)
	}
}

// TestSignalHandling tests signal handling (simulated)
func TestSignalHandling(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(
		WithLogger(mockLog),
		WithGlobalTimeout(100*time.Millisecond),
		WithSignals(syscall.SIGUSR1),
	)

	var shutdownCalled int32

	m.RegisterInterface("test", 50*time.Millisecond, func(ctx context.Context) error {
		atomic.AddInt32(&shutdownCalled, 1)
		return nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := m.shutdown(ctx)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	if atomic.LoadInt32(&shutdownCalled) != 1 {
		t.Error("shutdown was not called")
	}
}

// TestWaitForSignalAndShutdown_Simulated tests the shutdown flow directly
func TestWaitForSignalAndShutdown_Simulated(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(
		WithLogger(mockLog),
		WithGlobalTimeout(200*time.Millisecond),
	)

	var shutdownOrder []string

	m.RegisterInterface("http", 50*time.Millisecond, func(ctx context.Context) error {
		time.Sleep(10 * time.Millisecond)
		shutdownOrder = append(shutdownOrder, "http")
		return nil
	})

	m.RegisterInfrastructure("db", 50*time.Millisecond, func(ctx context.Context) error {
		time.Sleep(10 * time.Millisecond)
		shutdownOrder = append(shutdownOrder, "db")
		return nil
	})

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	if len(shutdownOrder) != 2 {
		t.Errorf("expected 2 components to shutdown, got %d", len(shutdownOrder))
	}

	if shutdownOrder[0] != "http" || shutdownOrder[1] != "db" {
		t.Errorf("unexpected shutdown order: %v", shutdownOrder)
	}
}

// TestParallelShutdown tests that components within same layer shutdown concurrently
func TestParallelShutdown(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	for i := 0; i < 5; i++ {
		m.RegisterInterface("component-"+string(rune(i)), time.Second, func(ctx context.Context) error {
			time.Sleep(50 * time.Millisecond)
			return nil
		})
	}

	start := time.Now()
	ctx := context.Background()
	err := m.shutdownLayer(ctx, InterfaceLayer)
	duration := time.Since(start)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	// If shutdown was parallel, total time should be ~50ms, not ~250ms
	if duration > 150*time.Millisecond {
		t.Errorf("shutdown took too long (%v), suggesting it wasn't parallel", duration)
	}
}

// TestErrorCollection tests that all errors are properly collected
func TestErrorCollection(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	errs := []error{
		errors.New("error 1"),
		errors.New("error 2"),
		errors.New("error 3"),
	}

	for i, e := range errs {
		errCopy := e
		m.RegisterInterface("component-"+string(rune(i)), time.Second, func(ctx context.Context) error {
			return errCopy
		})
	}

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err == nil {
		t.Fatal("expected error, got nil")
	}

	errStr := err.Error()
	for _, expectedErr := range errs {
		if !strings.Contains(errStr, expectedErr.Error()) {
			t.Errorf("expected error to contain %q, got %q", expectedErr.Error(), errStr)
		}
	}
}

// TestContextCancellation tests that shutdown respects context cancellation
func TestContextCancellation(t *testing.T) {
	m := NewManager()

	started := make(chan struct{})

	m.RegisterInterface("slow", time.Second, func(ctx context.Context) error {
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
			return nil
		}
	})

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		<-started
		cancel()
	}()

	err := m.shutdown(ctx)

	if err == nil {
		t.Error("expected error from context cancellation, got nil")
	}

	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

// TestMultipleLayersWithErrors tests error propagation across layers
func TestMultipleLayersWithErrors(t *testing.T) {
	m := NewManager()

	interfaceErr := errors.New("interface error")
	infraErr := errors.New("infrastructure error")

	m.RegisterInterface("http", time.Second, func(ctx context.Context) error {
		return interfaceErr
	})

	m.RegisterInfrastructure("db", time.Second, func(ctx context.Context) error {
		return infraErr
	})

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err == nil {
		t.Fatal("expected error, got nil")
	}

	// Both layers always run; both errors should be present.
	if !errors.Is(err, interfaceErr) {
		t.Errorf("expected error to contain interfaceErr, got %q", err)
	}
	if !errors.Is(err, infraErr) {
		t.Errorf("expected error to contain infraErr, got %q", err)
	}
}

// Benchmark tests
func BenchmarkShutdown(b *testing.B) {
	m := NewManager()

	for i := 0; i < 10; i++ {
		m.RegisterInterface("component", time.Second, func(ctx context.Context) error {
			return nil
		})
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.shutdown(ctx)
	}
}

func BenchmarkConcurrentRegistration(b *testing.B) {
	b.RunParallel(func(pb *testing.PB) {
		m := NewManager()
		i := 0
		for pb.Next() {
			m.RegisterInterface("component-"+string(rune(i)), time.Second, func(ctx context.Context) error {
				return nil
			})
			i++
		}
	})
}
