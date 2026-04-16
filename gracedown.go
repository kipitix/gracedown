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

// Logger — простой интерфейс логгера с одним методом
type Logger interface {
	Println(v ...any)
}

// defaultLogger используется, когда пользовательский логгер не предоставлен
type defaultLogger struct{}

func (l defaultLogger) Println(v ...any) {
	fmt.Println(v...)
}

// Layer представляет слой приложения DDD
type Layer int

const (
	// InterfaceLayer — HTTP, gRPC, обработчики (останавливается первым)
	InterfaceLayer Layer = iota
	// InfrastructureLayer — БД, кэш, очереди, внешние API (останавливается после интерфейсного слоя)
	InfrastructureLayer
)

func (l Layer) String() string {
	return []string{"Interface", "Infrastructure"}[l]
}

// Hook представляет функцию завершения компонента
type Hook struct {
	Name     string
	Layer    Layer
	Timeout  time.Duration
	Shutdown func(ctx context.Context) error
}

// Manager управляет плавным завершением всех компонентов
type Manager struct {
	hooks         []Hook
	mu            sync.Mutex
	logger        Logger
	globalTimeout time.Duration
	signals       []os.Signal
	shutdownChan  chan struct{}
	shutdownErr   error
}

// Option — функциональная опция для Manager
type Option func(*Manager)

// WithLogger устанавливает пользовательский логгер
func WithLogger(logger Logger) Option {
	return func(m *Manager) {
		m.logger = logger
	}
}

// WithGlobalTimeout устанавливает глобальный таймаут для всего процесса завершения
func WithGlobalTimeout(timeout time.Duration) Option {
	return func(m *Manager) {
		m.globalTimeout = timeout
	}
}

// WithSignals устанавливает пользовательские сигналы для прослушивания завершения
func WithSignals(signals ...os.Signal) Option {
	return func(m *Manager) {
		m.signals = signals
	}
}

// NewManager создаёт новый Manager с предоставленными опциями
func NewManager(opts ...Option) *Manager {
	m := &Manager{
		hooks:         make([]Hook, 0),
		logger:        defaultLogger{},
		globalTimeout: 30 * time.Second,
		signals:       []os.Signal{syscall.SIGINT, syscall.SIGTERM},
		shutdownChan:  make(chan struct{}),
	}

	for _, opt := range opts {
		opt(m)
	}

	return m
}

// RegisterInterface регистрирует компонент интерфейсного слоя (останавливается первым)
func (m *Manager) RegisterInterface(name string, timeout time.Duration, shutdown func(ctx context.Context) error) {
	m.register(name, InterfaceLayer, timeout, shutdown)
}

// RegisterInfrastructure регистрирует компонент инфраструктурного слоя (останавливается после интерфейсного)
func (m *Manager) RegisterInfrastructure(name string, timeout time.Duration, shutdown func(ctx context.Context) error) {
	m.register(name, InfrastructureLayer, timeout, shutdown)
}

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

// WaitForSignal ожидает настроенные сигналы и инициирует плавное завершение
// Возвращает ошибку, если произошла ошибка при завершении
func (m *Manager) WaitForSignal() error {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, m.signals...)
	<-quit

	m.logger.Println("🛑 Received shutdown signal, starting graceful shutdown...")

	ctx, cancel := context.WithTimeout(context.Background(), m.globalTimeout)
	defer cancel()

	if err := m.shutdown(ctx); err != nil {
		m.logger.Println(fmt.Sprintf("❌ Shutdown error: %v", err))
		m.shutdownErr = err
		close(m.shutdownChan)
		return err
	}

	close(m.shutdownChan)
	m.logger.Println("✅ All components stopped gracefully")
	return nil
}

// shutdown останавливает все компоненты в правильном порядке (Интерфейс → Инфраструктура)
func (m *Manager) shutdown(ctx context.Context) error {
	// Сначала останавливаем интерфейсный слой
	if err := m.shutdownLayer(ctx, InterfaceLayer); err != nil {
		return err
	}

	// Затем останавливаем инфраструктурный слой
	return m.shutdownLayer(ctx, InfrastructureLayer)
}

func (m *Manager) shutdownLayer(ctx context.Context, layer Layer) error {
	// Фильтруем хуки для указанного слоя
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

			// Создаём контекст с таймаутом, специфичным для компонента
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

	// Собираем все ошибки слоя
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

// Wait блокируется до завершения завершения (полезно для тестов)
func (m *Manager) Wait() {
	<-m.shutdownChan
}

// Err возвращает ошибку завершения, если она произошла
func (m *Manager) Err() error {
	return m.shutdownErr
}
