# gracedown [CHANGELOG](https://keepachangelog.com/en/1.1.0/)

## [0.0.2] - 2026-04-24

### Changed
- `WaitForSignalAndShutdown` теперь возвращает `error` вместо вызова `os.Exit` — решение о коде выхода остаётся за вызывающим кодом
- `EmergencyShutdown` теперь возвращает `error` вместо вызова `os.Exit`; параметры убраны — логирование причины и выбор кода выхода остаются за вызывающим кодом

### Fixed
- `EmergencyShutdown` игнорировал переданный `exitCode` и всегда завершался с кодом `0` или `1`
- `WaitForSignalAndShutdown` не вызывал `signal.Stop` после получения сигнала

### Internal
- Константы кодов выхода вынесены в отдельный файл `exitcodes.go`
- Исправлено имя переменной `InfrastructureErr` → `infrastructureErr`

---

## [0.0.1] - 2026-04-20

### Added
- `Manager` — оркестратор graceful shutdown с поддержкой функциональных опций
- Два слоя завершения: `InterfaceLayer` (HTTP, gRPC) и `InfrastructureLayer` (БД, кэши, очереди)
- Параллельное завершение компонентов внутри одного слоя
- `RegisterInterface` / `RegisterInfrastructure` — регистрация компонентов с индивидуальным таймаутом
- `WaitForSignalAndShutdown` — блокирует выполнение до получения OS-сигнала, затем запускает shutdown
- `EmergencyShutdown` — graceful shutdown при невосстановимой ошибке во время запуска или работы
- `WithLogger`, `WithGlobalTimeout`, `WithSignals` — функциональные опции
- Стандартные коды выхода из `sysexits.h` (64–78) и `ExitInterrupted` (130)
