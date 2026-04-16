package main

import (
	"context"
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

func main() {
	// Создаём менеджер с пользовательским логгером
	manager := gracedown.NewManager(
		gracedown.WithLogger(CustomLogger{prefix: "[SHUTDOWN]"}),
		gracedown.WithGlobalTimeout(45*time.Second),
	)

	// ========== ИНТЕРФЕЙСНЫЙ СЛОЙ ==========
	// Сервер API (порт 8080)
	apiMux := http.NewServeMux()
	apiMux.HandleFunc("/api/users", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Second) // Simulate long request
		w.Write([]byte(`{"users":[]}`))
	})

	apiServer := &http.Server{
		Addr:    ":8080",
		Handler: apiMux,
	}

	manager.RegisterInterface("API HTTP Server", 15*time.Second, func(ctx context.Context) error {
		return apiServer.Shutdown(ctx)
	})

	// Сервер метрик (порт 9090)
	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`go_goroutines 42`))
	})
	metricsMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	metricsServer := &http.Server{
		Addr:    ":9090",
		Handler: metricsMux,
	}

	manager.RegisterInterface("Metrics HTTP Server", 5*time.Second, func(ctx context.Context) error {
		return metricsServer.Shutdown(ctx)
	})

	// ========== ИНФРАСТРУКТУРНЫЙ СЛОЙ ==========
	// Компонент базы данных
	manager.RegisterInfrastructure("PostgreSQL", 10*time.Second, func(ctx context.Context) error {
		fmt.Println("Closing all database connections...")
		time.Sleep(2 * time.Second)
		return nil
	})

	// Компонент кэша Redis
	manager.RegisterInfrastructure("Redis", 3*time.Second, func(ctx context.Context) error {
		fmt.Println("Flushing Redis and closing connection...")
		time.Sleep(1 * time.Second)
		return nil
	})

	// Запускаем серверы
	go func() {
		fmt.Println("🚀 API Server starting on :8080")
		if err := apiServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("❌ API Server error: %v\n", err)
		}
	}()

	go func() {
		fmt.Println("📊 Metrics Server starting on :9090")
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("❌ Metrics Server error: %v\n", err)
		}
	}()

	// Ожидаем сигнал завершения и обрабатываем ошибку
	if err := manager.WaitForSignal(); err != nil {
		fmt.Printf("❌ Graceful shutdown failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("✅ Application stopped successfully")
	os.Exit(0)
}
