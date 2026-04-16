package gracedown

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"
)

func TestManager_NewManager_WithDefaults(t *testing.T) {
	m := NewManager()

	if m.logger == nil {
		t.Error("expected logger to be set")
	}

	if m.globalTimeout != 30*time.Second {
		t.Errorf("expected globalTimeout to be 30s, got %v", m.globalTimeout)
	}

	if len(m.signals) != 2 {
		t.Errorf("expected 2 signals, got %d", len(m.signals))
	}
}

func TestManager_WithOptions(t *testing.T) {
	customLogger := &testLogger{t: t}
	m := NewManager(
		WithLogger(customLogger),
		WithGlobalTimeout(10*time.Second),
		WithSignals(TestSignal),
	)

	if m.logger != customLogger {
		t.Error("expected custom logger to be set")
	}

	if m.globalTimeout != 10*time.Second {
		t.Errorf("expected globalTimeout to be 10s, got %v", m.globalTimeout)
	}

	if len(m.signals) != 1 || m.signals[0] != TestSignal {
		t.Errorf("expected signals to contain TestSignal")
	}
}

func TestManager_EmptyLayerShutdown(t *testing.T) {
	m := NewManager()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Только регистрируем компонент инфраструктуры
	m.RegisterInfrastructure("db", 100*time.Millisecond, func(ctx context.Context) error {
		return nil
	})

	// Останавливаем интерфейсный слой (должен быть пустым)
	if err := m.shutdownLayer(ctx, InterfaceLayer); err != nil {
		t.Errorf("expected no error when shutting down empty interface layer, got %v", err)
	}

	// Останавливаем инфраструктурный слой
	if err := m.shutdownLayer(ctx, InfrastructureLayer); err != nil {
		t.Errorf("expected no error when shutting down infrastructure layer, got %v", err)
	}
}

func TestManager_ComponentTimeout(t *testing.T) {
	m := NewManager(WithGlobalTimeout(500 * time.Millisecond))

	// Регистрируем компонент, который работает дольше своего таймаута
	m.RegisterInterface("slow-server", 10*time.Millisecond, func(ctx context.Context) error {
		// Это должно быть отменено из-за таймаута компонента
		time.Sleep(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := m.shutdown(ctx)
	if err == nil {
		t.Fatal("expected error from component timeout, got nil")
	}

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded error, got %v", err)
	}
}

// testLogger — простой логгер для тестирования
type testLogger struct {
	t *testing.T
}

func (l *testLogger) Println(v ...any) {
	l.t.Log(v...)
}

// TestSignal — сигнал, используемый для тестирования
var TestSignal os.Signal = syscall.SIGUSR1
