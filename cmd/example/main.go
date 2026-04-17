package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"gitverse.ru/kipitix/gracedown"
)

// CustomLogger реализует интерфейс Logger
type CustomLogger struct {
	prefix string
}

func (l CustomLogger) Println(args ...any) {
	allArgs := append([]any{l.prefix}, args...)
	fmt.Println(allArgs...)
}

// Database представляет подключение к базе данных
type Database struct {
	connected bool
}

func NewDatabase() *Database {
	return &Database{connected: false}
}

func (db *Database) Connect(ctx context.Context) error {
	fmt.Println("🔄 Connecting to PostgreSQL...")

	// Симулируем процесс подключения
	select {
	case <-ctx.Done():
		return fmt.Errorf("connection timeout: %w", ctx.Err())
	case <-time.After(2 * time.Second):
		// Симуляция ошибки подключения (раскомментируйте для теста EmergencyShutdown)
		// return errors.New("failed to connect to PostgreSQL: connection refused")
		db.connected = true
		fmt.Println("✅ PostgreSQL connected")
		return nil
	}
}

func (db *Database) Close(ctx context.Context) error {
	if !db.connected {
		return nil
	}
	fmt.Println("🔄 Closing PostgreSQL connections...")
	time.Sleep(1 * time.Second)
	db.connected = false
	fmt.Println("✅ PostgreSQL closed")
	return nil
}

// RedisCache представляет подключение к Redis
type RedisCache struct {
	connected bool
}

func NewRedisCache() *RedisCache {
	return &RedisCache{connected: false}
}

func (r *RedisCache) Connect(ctx context.Context) error {
	fmt.Println("🔄 Connecting to Redis...")

	select {
	case <-ctx.Done():
		return fmt.Errorf("connection timeout: %w", ctx.Err())
	case <-time.After(1 * time.Second):
		// Симуляция ошибки подключения (раскомментируйте для теста EmergencyShutdown)
		// return errors.New("failed to connect to Redis: no reachable nodes")
		r.connected = true
		fmt.Println("✅ Redis connected")
		return nil
	}
}

func (r *RedisCache) Close(ctx context.Context) error {
	if !r.connected {
		return nil
	}
	fmt.Println("🔄 Flushing Redis and closing connection...")
	time.Sleep(500 * time.Millisecond)
	r.connected = false
	fmt.Println("✅ Redis closed")
	return nil
}

// MessageQueue представляет подключение к RabbitMQ/Kafka
type MessageQueue struct {
	connected bool
}

func NewMessageQueue() *MessageQueue {
	return &MessageQueue{connected: false}
}

func (mq *MessageQueue) Connect(ctx context.Context) error {
	fmt.Println("🔄 Connecting to RabbitMQ...")

	select {
	case <-ctx.Done():
		return fmt.Errorf("connection timeout: %w", ctx.Err())
	case <-time.After(3 * time.Second):
		// Симуляция ошибки подключения (раскомментируйте для теста EmergencyShutdown)
		// return errors.New("failed to connect to RabbitMQ: authentication failed")
		mq.connected = true
		fmt.Println("✅ RabbitMQ connected")
		return nil
	}
}

func (mq *MessageQueue) Close(ctx context.Context) error {
	if !mq.connected {
		return nil
	}
	fmt.Println("🔄 Closing RabbitMQ channels and connection...")
	time.Sleep(1 * time.Second)
	mq.connected = false
	fmt.Println("✅ RabbitMQ closed")
	return nil
}

func main() {
	// Создаём менеджер с пользовательским логгером
	manager := gracedown.NewManager(
		gracedown.WithLogger(CustomLogger{prefix: "[GRACEDOWN]"}),
		gracedown.WithGlobalTimeout(45*time.Second),
	)

	// ========== ИНИЦИАЛИЗАЦИЯ ИНФРАСТРУКТУРЫ ==========
	// Создаём контекст с таймаутом для инициализации
	initCtx, initCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer initCancel()

	// Инициализируем базу данных
	db := NewDatabase()
	if err := db.Connect(initCtx); err != nil {
		fmt.Printf("❌ Failed to initialize database: %v\n", err)
		// Используем EmergencyShutdown для корректного завершения при ошибке инициализации
		manager.EmergencyShutdown(
			fmt.Errorf("database initialization failed: %w", err),
			gracedown.ExitUnavailable, // код 69 - сервис недоступен
		)
		return // Эта строка не выполнится из-за os.Exit в EmergencyShutdown
	}
	manager.RegisterInfrastructure("PostgreSQL", 10*time.Second, db.Close)

	// Инициализируем Redis
	redis := NewRedisCache()
	if err := redis.Connect(initCtx); err != nil {
		fmt.Printf("❌ Failed to initialize Redis: %v\n", err)
		manager.EmergencyShutdown(
			fmt.Errorf("redis initialization failed: %w", err),
			gracedown.ExitUnavailable,
		)
		return
	}
	manager.RegisterInfrastructure("Redis", 5*time.Second, redis.Close)

	// Инициализируем очередь сообщений
	mq := NewMessageQueue()
	if err := mq.Connect(initCtx); err != nil {
		fmt.Printf("❌ Failed to initialize Message Queue: %v\n", err)
		manager.EmergencyShutdown(
			fmt.Errorf("message queue initialization failed: %w", err),
			gracedown.ExitUnavailable,
		)
		return
	}
	manager.RegisterInfrastructure("RabbitMQ", 8*time.Second, mq.Close)

	// ========== ИНТЕРФЕЙСНЫЙ СЛОЙ ==========
	// Сервер API (порт 8080)
	apiMux := http.NewServeMux()
	apiMux.HandleFunc("/api/users", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Second) // Симуляция долгого запроса
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"users":[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"}]}`))
	})
	apiMux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"healthy","timestamp":"` + time.Now().Format(time.RFC3339) + `"}`))
	})

	apiServer := &http.Server{
		Addr:         ":8080",
		Handler:      apiMux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	manager.RegisterInterface("API HTTP Server", 15*time.Second, func(ctx context.Context) error {
		return apiServer.Shutdown(ctx)
	})

	// Сервер метрик (порт 9090)
	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte(`# HELP go_goroutines Number of goroutines
# TYPE go_goroutines gauge
go_goroutines 42
# HELP http_requests_total Total HTTP requests
# TYPE http_requests_total counter
http_requests_total{method="GET",endpoint="/api/users"} 1337
`))
	})
	metricsMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok","services":{"database":"healthy","redis":"healthy","rabbitmq":"healthy"}}`))
	})

	metricsServer := &http.Server{
		Addr:    ":9090",
		Handler: metricsMux,
	}

	manager.RegisterInterface("Metrics HTTP Server", 5*time.Second, func(ctx context.Context) error {
		return metricsServer.Shutdown(ctx)
	})

	// ========== ЗАПУСК СЕРВЕРОВ ==========
	// Канал для отслеживания ошибок запуска серверов
	serverErrors := make(chan error, 2)

	go func() {
		fmt.Println("🚀 API Server starting on :8080")
		if err := apiServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- fmt.Errorf("API Server error: %w", err)
		}
	}()

	go func() {
		fmt.Println("📊 Metrics Server starting on :9090")
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- fmt.Errorf("Metrics Server error: %w", err)
		}
	}()

	// Запускаем горутину для мониторинга ошибок серверов
	go func() {
		select {
		case err := <-serverErrors:
			// Если какой-то сервер упал с ошибкой, инициируем аварийное завершение
			manager.EmergencyShutdown(err, gracedown.ExitIOErr)
		}
	}()

	// Даём серверам время на запуск
	time.Sleep(100 * time.Millisecond)

	fmt.Println("✅ Application started successfully")
	fmt.Println("📝 Press Ctrl+C to initiate graceful shutdown")
	fmt.Println("📝 Or send SIGTERM signal: kill -TERM", os.Getpid())

	// Ожидаем сигнал завершения (SIGINT или SIGTERM)
	// Этот метод блокирует выполнение до получения сигнала,
	// затем выполняет graceful shutdown и вызывает os.Exit
	manager.WaitForSignalAndShutdown()
}
