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

// Стандартные коды ошибок выхода на основе sysexits.h
const (
	ExitSuccess = 0 // успешное завершение
	ExitFailure = 1 // общая ошибка (catchall)

	// sysexits.h коды (диапазон 64–78)
	ExitUsage        = 64 // неправильное использование команды (неверные аргументы и т.д.)
	ExitDataErr      = 65 // ошибка во входных данных (неверный формат, некорректные данные)
	ExitNoInput      = 66 // входной файл не существует или недоступен
	ExitNoUser       = 67 // указанный пользователь не существует
	ExitNoHost       = 68 // указанный хост не существует
	ExitUnavailable  = 69 // сервис недоступен (например, не может подключиться к базе данных)
	ExitSoftware     = 70 // внутренняя программная ошибка (ошибка в логике ПО)
	ExitOSErr        = 71 // системная ошибка (нельзя создать файл, не хватает памяти и т.д.)
	ExitOSFile       = 72 // критическая ошибка файловой системы (битый файл, повреждённый заголовок)
	ExitCannotCreate = 73 // невозможно создать выходной файл
	ExitIOErr        = 74 // ошибка ввода/вывода
	ExitTempFail     = 75 // временная ошибка (стоит повторить позже)
	ExitProtocol     = 76 // ошибка удалённого протокола
	ExitNoPerm       = 77 // недостаточно прав для выполнения операции
	ExitConfig       = 78 // ошибка конфигурации
)

// Дополнительно: наиболее часто используемые нестандартные коды
const (
	ExitInterrupted = 130 // прерывание по Ctrl+C (SIGINT)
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
	switch l {
	case InterfaceLayer:
		return "Interface"
	case InfrastructureLayer:
		return "Infrastructure"
	default:
		return ""
	}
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

// register добавляет новый компонент в менеджер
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

// WaitForSignalAndShutdown ожидает настроенные сигналы и инициирует плавное завершение
// Возвращает ошибку, если возникла ошибка при остановке любого компонента
// Вме ошибки объединяются в одну через errors.Join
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

// shutdown останавливает все компоненты в правильном порядке (Интерфейс → Инфраструктура)
func (m *Manager) shutdown(ctx context.Context) error {
	// Сначала останавливаем интерфейсный слой
	interfaceErr := m.shutdownLayer(ctx, InterfaceLayer)
	// Затем останавливаем инфраструктурный слой
	InfrastructureErr := m.shutdownLayer(ctx, InfrastructureLayer)
	// Возворащаем объединённые ошибки
	return errors.Join(interfaceErr, InfrastructureErr)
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
