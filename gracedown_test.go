package gracedown

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// mockLogger implements Logger interface for testing
type mockLogger struct {
	messages []string
}

func (m *mockLogger) Println(v ...any) {
	if len(v) > 0 {
		m.messages = append(m.messages, v[0].(string))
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

	// Test that shutdown function is properly stored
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

	var shutdownOrder []string

	m.RegisterInterface("http", time.Second, func(ctx context.Context) error {
		shutdownOrder = append(shutdownOrder, "http")
		return nil
	})

	m.RegisterInfrastructure("db", time.Second, func(ctx context.Context) error {
		shutdownOrder = append(shutdownOrder, "db")
		return nil
	})

	m.RegisterInterface("grpc", time.Second, func(ctx context.Context) error {
		shutdownOrder = append(shutdownOrder, "grpc")
		return nil
	})

	m.RegisterInfrastructure("cache", time.Second, func(ctx context.Context) error {
		shutdownOrder = append(shutdownOrder, "cache")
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

	// Check that interface layer components shutdown before infrastructure
	interfaceDone := false
	for _, name := range shutdownOrder {
		if name == "db" || name == "cache" {
			interfaceDone = true
		}
		if interfaceDone && (name == "http" || name == "grpc") {
			t.Error("infrastructure layer shutdown before interface layer completed")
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

	// Check that all errors are joined
	errStr := err.Error()
	if !contains(errStr, expectedErr1.Error()) || !contains(errStr, expectedErr2.Error()) {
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

	// Check that appropriate messages were logged
	if len(mockLog.messages) < 2 {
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

	// Test interface layer shutdown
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

	// Test infrastructure layer shutdown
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

	// Register components concurrently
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

	// Wait for all registrations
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

	// This just ensures it doesn't panic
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
		{Layer(999), ""}, // Invalid layer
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

// TestEmergencyShutdown tests emergency shutdown functionality
func TestEmergencyShutdown(t *testing.T) {
	// Since EmergencyShutdown calls os.Exit, we need to test it differently
	// We'll test the shutdown logic without os.Exit by mocking or testing components separately

	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	var shutdownCalled bool
	m.RegisterInterface("test", time.Second, func(ctx context.Context) error {
		shutdownCalled = true
		return nil
	})

	// We can't fully test EmergencyShutdown as it calls os.Exit
	// Instead, test that shutdown logic works
	ctx := context.Background()
	err := m.shutdown(ctx)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !shutdownCalled {
		t.Error("shutdown was not called")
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

	// Simulate signal handling by directly calling shutdown
	// Full signal test would require process-level testing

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

// TestWaitForSignalAndShutdown tests the full shutdown flow
// This test is more complex as it involves actual signals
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

	// Instead of testing WaitForSignalAndShutdown directly (which calls os.Exit),
	// we test the underlying shutdown mechanism
	ctx := context.Background()
	err := m.shutdown(ctx)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	if len(shutdownOrder) != 2 {
		t.Errorf("expected 2 components to shutdown, got %d", len(shutdownOrder))
	}

	// Verify order
	if shutdownOrder[0] != "http" || shutdownOrder[1] != "db" {
		t.Errorf("unexpected shutdown order: %v", shutdownOrder)
	}
}

// TestParallelShutdown tests that components within same layer shutdown concurrently
func TestParallelShutdown(t *testing.T) {
	mockLog := &mockLogger{}
	m := NewManager(WithLogger(mockLog))

	var sequentialTimes []time.Duration
	var mu sync.Mutex

	// Create components that take different times
	for i := 0; i < 5; i++ {
		m.RegisterInterface("component-"+string(rune(i)), time.Second, func(ctx context.Context) error {
			start := time.Now()
			time.Sleep(50 * time.Millisecond)
			mu.Lock()
			sequentialTimes = append(sequentialTimes, time.Since(start))
			mu.Unlock()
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

	errors := []error{
		errors.New("error 1"),
		errors.New("error 2"),
		errors.New("error 3"),
	}

	for i, err := range errors {
		errCopy := err
		m.RegisterInterface("component-"+string(rune(i)), time.Second, func(ctx context.Context) error {
			return errCopy
		})
	}

	ctx := context.Background()
	err := m.shutdown(ctx)

	if err == nil {
		t.Fatal("expected error, got nil")
	}

	// Check that all errors are present
	errStr := err.Error()
	for _, expectedErr := range errors {
		if !contains(errStr, expectedErr.Error()) {
			t.Errorf("expected error to contain %q, got %q", expectedErr.Error(), errStr)
		}
	}
}

// TestContextCancellation tests that shutdown respects context cancellation
func TestContextCancellation(t *testing.T) {
	m := NewManager()

	started := make(chan struct{})
	completed := make(chan struct{})

	m.RegisterInterface("slow", time.Second, func(ctx context.Context) error {
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
			close(completed)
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

	// Should return interface error first, infrastructure errors shouldn't be reached
	// because shutdown stops on first layer error
	errStr := err.Error()
	if !contains(errStr, interfaceErr.Error()) {
		t.Errorf("expected error to contain interface error, got %q", errStr)
	}
}

// Helper function for string contains check
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 ||
		(len(s) > 0 && len(substr) > 0 && findSubstring(s, substr)))
}

func findSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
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
