# ADR-0008. GlitchTip локально вместо self-hosted Sentry

**Статус:** принято, 19.10.2026
**Альтернатива:** self-hosted Sentry

## Контекст

Нужен сбор необработанных ошибок и паник из Go-сервисов, web и Python-сервисов.
По ТЗ в сервисах используется **Sentry SDK** — это зафиксировано.
Вопрос только в бэкенде, который принимает события.

## Решение

- **В сервисах:** Sentry SDK (как в ТЗ) — `sentry-go`, `@sentry/nextjs`, `sentry-sdk`.
- **Локальный бэкенд:** **GlitchTip** 6.2.6 — реализует протокол Sentry,
  переиспользует уже поднятые PostgreSQL и Valkey.

## Почему не self-hosted Sentry

| | GlitchTip | self-hosted Sentry |
|---|---|---|
| Контейнеров | 2 (web + worker) | ~10 (web, worker, cron, relay, snuba-api, snuba-consumer, ClickHouse, Kafka, Redis, Postgres) |
| RAM | ~600 МБ | 8+ ГБ |
| Своя Kafka и ClickHouse | не нужны | нужны (Snuba) |
| Протокол Sentry | совместим (DSN, envelope) | эталон |
| Функциональность | issues, события, релизы, базовые алерты | + performance, profiling, replays, cron monitors |
| Лицензия | MIT | FSL (functional source license) |

Решающий аргумент — ресурсы. Self-hosted Sentry поднимает **свою** Kafka и **свой**
ClickHouse. В окружении, где Kafka и ClickHouse уже есть и заняты бизнес-данными,
это либо второй набор тех же компонентов (+8 ГБ), либо опасное переиспользование.
На профиле `core` в 13 ГБ это неприемлемо.

Поскольку в сервисах стоит именно Sentry SDK, смена бэкенда — это замена `SENTRY_DSN`.
В проде можно направить DSN на Sentry SaaS или на self-hosted Sentry без изменений в коде.

## Последствия

- Performance monitoring и profiling Sentry локально недоступны. Это закрыто
  другим инструментом: трейсы идут в Tempo через OpenTelemetry, и именно там
  смотрят задержки. Разделение «ошибки — в GlitchTip, задержки — в Tempo» осознанное.
- Часть полей событий Sentry SDK GlitchTip игнорирует (например, детальные
  profiling-кадры) — события при этом принимаются без ошибок.
- `SENTRY_DSN` по умолчанию пустой: до `make seed-glitchtip` SDK работает в no-op режиме,
  чтобы сервисы не падали и не спамили в лог при отсутствии бэкенда.
