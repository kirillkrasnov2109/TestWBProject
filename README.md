# trend-service

> **Репозиторий:** https://github.com/kirillkrasnov2109/TrendService

Сервис виджета **«Сейчас ищут»** для маркетплейса.

Читает поток поисковых событий из Kafka/Redpanda, поддерживает точное скользящее окно 5 минут в памяти (300 × 1-секундных бакетов) и отдаёт Top-N запросов за **O(1)** — одним атомарным чтением предвычисленного снимка.

---

## Содержание

1. [Локальный запуск](#локальный-запуск)
2. [API](#api)
3. [Контракт данных (Kafka)](#контракт-данных-kafka)
4. [Архитектура и обоснование структур данных](#архитектура-и-обоснование-структур-данных)
5. [Trade-offs и решённые проблемы постановки](#trade-offs-и-решённые-проблемы-постановки)
6. [Метрики (Prometheus)](#метрики-prometheus)
7. [Нагрузочное тестирование](#нагрузочное-тестирование)
8. [Переменные окружения](#переменные-окружения)

---

## Локальный запуск

**Зависимости:** Docker, Docker Compose, Go 1.22+, jq (для примеров).

```bash
git clone <repo>
cd trend-service

# Поднять весь стек (Redpanda, MongoDB, PostgreSQL, Prometheus, сервис)
make up

# Подождать ~20 секунд пока все контейнеры пройдут health-check
# Убедиться, что сервис готов:
curl http://localhost:8080/ready | jq .

# Публиковать синтетические события (1000 событий/с, 200 уникальных пользователей)
make produce

# Через 10 секунд (SNAPSHOT_INTERVAL=10s в docker-compose) появится первый снимок
make trends
```

### Остановить стек

```bash
make down   # docker compose down -v (удаляет volumes)
```

### Логи сервиса

```bash
make logs
```

### Запуск без Docker (требуются внешние зависимости)

```bash
make run    # go run ./cmd/trend-service
```

---

## API

| Метод      | URL                          | Описание                                          |
|------------|------------------------------|---------------------------------------------------|
| `GET`      | `/v1/trends`                 | Топ-N поисковых запросов за последние 5 минут     |
| `GET`      | `/v1/queries/stats`          | Живая статистика по конкретному запросу           |
| `GET`      | `/v1/stop-list`              | Список активных правил стоп-листа                 |
| `POST`     | `/v1/stop-list`              | Добавить правило (exact / token / phrase / regex) |
| `DELETE`   | `/v1/stop-list/{id}`         | Удалить правило по ID                             |
| `GET`      | `/live`                     | Liveness probe (всегда 200 пока процесс жив)      |
| `GET`      | `/ready`                    | Readiness probe с детализацией по компонентам     |
| `GET`      | `/metrics`                   | Prometheus-метрики                                |

### GET /v1/trends

```bash
curl 'http://localhost:8080/v1/trends?limit=5' | jq .
```

```json
{
  "generated_at": "2024-01-15T12:00:10Z",
  "window_sec": 300,
  "match": "exact",
  "limit": 5,
  "items": [
    {
      "rank": 1,
      "query": "кроссовки найк",
      "exact_key": "кроссовки найк",
      "score": 847,
      "raw_count": 1243,
      "unique_actors": 891
    },
    {
      "rank": 2,
      "query": "iphone 15 pro",
      "exact_key": "iphone 15 pro",
      "score": 612,
      "raw_count": 891,
      "unique_actors": 634
    }
  ]
}
```

**Параметры:**
- `limit` — число записей (default: 10, max: 100)
- `match` — режим матчинга (сейчас поддерживается только `exact`)

Поля ответа:
- `score` — взвешенная популярность с ограничением вклада одного актора (≤ `ACTOR_QUERY_LIMIT`)
- `raw_count` — полное число событий без ограничений (для аналитики)
- `unique_actors` — число уникальных пользователей/устройств

### GET /v1/queries/stats

```bash
curl 'http://localhost:8080/v1/queries/stats?query=кроссовки+найк' | jq .
```

```json
{
  "query": "кроссовки найк",
  "exact_key": "кроссовки найк",
  "match": "exact",
  "score": 847,
  "raw_count": 1243,
  "unique_actors": 891
}
```

### Стоп-лист

```bash
# Добавить точное слово
curl -X POST http://localhost:8080/v1/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"value":"казино","type":"exact","reason":"нарушение политики"}' | jq .

# Добавить по токену (слово встречается в любой позиции запроса)
curl -X POST http://localhost:8080/v1/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"value":"эротика","type":"token","reason":"18+"}' | jq .

# Добавить regex
curl -X POST http://localhost:8080/v1/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"value":"^купить.*дёшево$","type":"regex","reason":"накрутка"}' | jq .
```

```json
{
  "id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "value": "казино",
  "type": "exact",
  "reason": "нарушение политики",
  "created_at": "2024-01-15T12:00:00Z",
  "updated_at": "2024-01-15T12:00:00Z"
}
```

```bash
# Список активных правил
curl http://localhost:8080/v1/stop-list | jq .

# Удалить правило по ID
curl -X DELETE http://localhost:8080/v1/stop-list/3fa85f64-5717-4562-b3fc-2c963f66afa6 | jq .
```

**Типы правил:**

| Тип      | Описание                                          |
|----------|---------------------------------------------------|
| `exact`  | Точное совпадение всего запроса                   |
| `token`  | Запрос содержит это слово как токен               |
| `phrase` | Запрос содержит точную фразу                      |
| `regex`  | Регулярное выражение применяется к запросу        |

Правила применяются динамически — без перезапуска сервиса, источник истины в PostgreSQL.

### GET /ready

```bash
curl http://localhost:8080/ready | jq .
```

```json
{
  "status": "ok",
  "components": {
    "mongo": "ok",
    "postgres": "ok",
    "stop_list_cache": "ok",
    "snapshot": "ok",
    "consumer": "ok"
  }
}
```

`200 OK` когда все компоненты готовы, `503 Service Unavailable` если хотя бы один — `"fail"`.

---

## Контракт данных (Kafka)

**Топик:** `search.events.raw`  
**Формат:** JSON, UTF-8, одно событие на сообщение.  
**Ключ партиции:** `user_id_hash` — обеспечивает locality для per-user rate-limiting.

```json
{
  "event_id":      "550e8400-e29b-41d4-a716-446655440000",
  "occurred_at":   "2024-01-15T12:00:00.123Z",
  "query":         "кроссовки найк мужские",
  "user_id_hash":  "a3f8c1d2e4b56789...",
  "session_id":    "sess_xyz789",
  "device_id_hash":"b4e9d3f1a2c56789...",
  "ip_hash":       "c5f0e4g2b3d67890...",
  "source":        "web",
  "region":        "RU",
  "locale":        "ru-RU"
}
```

**Обоснование полей:**

| Поле            | Зачем нужно                                                                                         |
|-----------------|-----------------------------------------------------------------------------------------------------|
| `event_id`      | UUID v4. Служит `_id` в MongoDB — идемпотентный индекс предотвращает задвоение при перезапуске консьюмера. |
| `occurred_at`   | Авторитетное время из сервиса поиска, не время попадания в Kafka. Нужно для точного скользящего окна — при лаге консьюмера события всё равно попадут в правильный бакет. |
| `query`         | Сам текст запроса — главные данные. Нормализуется (lowercase + collapse whitespace) в `ExactKey`.    |
| `user_id_hash`  | SHA-256(stable_user_id). Стабильный идентификатор пользователя для per-actor rate-limiting. Хеш хранит приватность. |
| `session_id`    | Идентификатор сессии. Дополнительный сигнал: один `user_id_hash` + много сессий = подозрительно.    |
| `device_id_hash`| SHA-256(device_fingerprint). Стабильнее сессии для мобильных клиентов.                              |
| `ip_hash`       | SHA-256(raw_ip). Последний резерв идентификации актора без хранения PII.                             |
| `source`        | `web` / `mobile` / `api`. Позволяет фильтровать известные источники парсеров.                       |
| `region`        | ISO 3166-1 alpha-2. Для региональной аналитики и будущей персонализации.                            |
| `locale`        | BCP-47. Для языковой сегментации и локализации виджета.                                             |

**Приоритет актора** (для rate-limiting): `user_id_hash` > `device_id_hash` > `session_id` > `ip_hash`.  
Требование: **хотя бы одно поле идентификации актора обязательно**. Сообщение без актора отклоняется.

---

## Архитектура и обоснование структур данных

```
Kafka/Redpanda
      │  JSON events
      ▼
┌─────────────┐   decode → validate → classify
│  Consumer   │──────────────────────────────────────────────┐
└─────────────┘                                              │
       │ at-least-once, manual offset commit                 │
       ▼                                                     ▼
┌─────────────┐  raw event      ┌──────────────────────────────────┐
│   MongoDB   │◄────────────────│          Pipeline                │
│ raw_logs    │                 │  1. JSON decode                   │
│ class_logs  │◄────────────────│  2. Validate                     │
│ snapshots   │◄─── periodic    │  3. Insert raw → MongoDB         │
└─────────────┘                 │  4. Classify → ExactKey          │
                                │  5. Insert classified → MongoDB  │
┌─────────────┐  stop-list      │  6. AddEvent → Aggregator        │
│  PostgreSQL │  on startup     └──────────┬───────────────────────┘
│  stop_list  │  and on change             │
│  audit_log  │                            ▼
└─────────────┘          ┌─────────────────────────────────────┐
                          │  Aggregator (300 × 1s ring buffer)  │
                          │  ─────────────────────────────────  │
                          │  rawTotals   map[key]int64           │
                          │  actorContrib map[key]map[actor]int64│
                          │  dedupSet    map[event_id]struct{}   │
                          └──────────────┬──────────────────────┘
                                         │ every SNAPSHOT_INTERVAL
                                         ▼
                          ┌──────────────────────────────────────┐
                          │  BuildSnapshot                        │
                          │  • cap actor contrib at ACTOR_QUERY_LIMIT│
                          │  • anomaly filter (raw/ua > threshold)│
                          │  • stop-list exclude                  │
                          │  • sort score desc                    │
                          └──────────────┬───────────────────────┘
                                         │ persist to MongoDB
                                         ▼
                          ┌──────────────────────────────────────┐
                          │  atomic.Pointer[TrendSnapshot]        │
                          └──────────────┬───────────────────────┘
                                         │ atomic.Load()
                                         ▼
                               GET /v1/trends  →  JSON
```

### Hot storage: кольцевой буфер из 300 секундных бакетов

**Почему не минутные бакеты?**  
Классический подход — 6 минутных бакетов, ошибка окна до 60 секунд. Мы используем 300 × 1-секундных бакетов, ошибка — не более 1 секунды.

**Структура бакета:**
```
bucket {
    rawCounts  map[exact_key]int64             // для raw_count
    actorRaw   map[exact_key]map[actor_key]int64 // для score и unique_actors
    eventIDs   []string                         // для очистки dedupSet при вытеснении
}
```

- **Запись (`AddEvent`):** `O(1)` — increment под кратким `sync.Mutex`.
- **Вытеснение бакета:** субтрактирует данные из накопленных totals и удаляет event_id из dedupSet. Память строго ограничена — 300 × (текущий бакет) записей.
- **Дедупликация:** `dedupSet` хранит event_id всех событий в окне. Повторная доставка из Kafka (at-least-once) безопасна.

### Read path: атомарный указатель на снимок

```go
topSnap atomic.Pointer[model.TrendSnapshot]
```

`GET /v1/trends` делает ровно **один** `atomic.Load()` — никаких локов, никаких вычислений, никакого I/O.

**Результат бенчмарка (Intel Core i7-7700HQ):**
```
BenchmarkGetSnapshot-8    1000000000    0.26 ns/op    0 B/op    0 allocs/op
```

Теоретический потолок — десятки миллионов RPS на одной машине, ограничен только JSON-сериализацией.

### Score vs. raw_count

`score` — взвешенная популярность с ограничением вклада одного актора:
```
score(query) = Σ  min(actor_events, ACTOR_QUERY_LIMIT)
              actors
```

`raw_count` — полное число событий без ограничений (хранится для аналитики).

Это означает: бот, отправивший 10 000 запросов, вносит в score ровно `ACTOR_QUERY_LIMIT`, а не 10 000.

### Stop-list: in-memory RWMutex map

В памяти — `sync.RWMutex` + `map[string]struct{}` / regex / token index.  
На чтение в `BuildSnapshot`: один `RLock` на весь проход без блокировки записи.  
Источник истины — PostgreSQL. Перезапуск сервиса не теряет правила.

### Cold storage: MongoDB

Используется **только для аудита и истории**, никогда не на пути чтения `/v1/trends`.  
Записи синхронные (в пределах pipeline), но MongoDB упадёт — консьюмер вернёт ошибку без commit, сообщение будет перечитано.

---

## Trade-offs и решённые проблемы постановки

В постановке задачи намеренно присутствуют неточности. Вот как мы их решили:

| Проблема | Наше решение |
|---|---|
| **«Последние 5 минут» — точная или приблизительная граница?** | Выбрали точную: 300 × 1-секундных бакетов. Ошибка окна ≤ 1 с. Это дороже классических 6 минутных бакетов по памяти, но не критично при разумном числе уникальных запросов. |
| **«Популярность» — что считать?** | Не просто количество событий, а взвешенный score с ограничением вклада одного актора. Отражает число реальных уникальных интересантов, а не объём трафика. |
| **Что считать «одним запросом»?** `Кроссовки` и `кроссовки` — одно? | Нормализуем: lower-case + collapse-whitespace + yo→ye (ё→е) + NFC Unicode. `«Кроссовки найк»` и `«кроссовки  найк»` → один `ExactKey`. |
| **Конкуренты/парсеры — один актор, 10 000 одинаковых запросов.** | Два уровня защиты: (1) score ограничен `ACTOR_QUERY_LIMIT` per actor — в топ попадает, но с нормальным весом. (2) anomaly filter: если `raw_count / unique_actors > 50`, запрос подавляется из снимка полностью. |
| **Анонимные пользователи (нет user_id)** | Используем fallback chain: `user_id_hash` > `device_id_hash` > `session_id` > `ip_hash`. Хотя бы один идентификатор обязателен — иначе событие отклоняется на валидации. |
| **Перезапуск консьюмера → повторная доставка событий** | `event_id` = `_id` в MongoDB (уникальный индекс) — задвоения в cold storage нет. В aggregator `dedupSet` хранит event_id в пределах окна — hot storage тоже идемпотентен. |
| **Перезапуск сервиса → hot window пуста** | При перезапуске первые `SNAPSHOT_INTERVAL` секунд виджет возвращает пустой список. Предыдущий снимок из MongoDB восстанавливается при старте (загружается в `topSnap` до первого пересчёта), так что кратковременный рестарт не обнуляет виджет. |
| **Точность события: время сервиса или время Kafka?** | `occurred_at` из источника. Если брокер лагает на 30 секунд, события всё равно попадают в правильный бакет по времени события, а не по времени консьюмирования. |
| **Снимок может быть устаревшим** | Максимальная задержка = `SNAPSHOT_INTERVAL` (10 с в docker-compose, 30 с по умолчанию). Это приемлемо для виджета: пользователь не замечает обновление с задержкой 10–30 секунд. |

---

## Метрики (Prometheus)

UI доступен на `http://localhost:9090` (после `make up`).  
Raw метрики: `http://localhost:8080/metrics`.

| Метрика | Тип | Что показывает |
|---|---|---|
| `raw_events_consumed_total` | Counter | Всего сообщений получено из Kafka |
| `raw_events_invalid_total` | Counter | Отброшено из-за ошибки JSON/валидации |
| `raw_events_deduplicated_total` | Counter | Дубли, игнорированные dedupSet |
| `kafka_consumer_errors_total` | Counter | Ошибки fetch/commit |
| `raw_events_written_to_mongo_total` | Counter | Сырых событий записано в MongoDB |
| `classified_events_written_to_mongo_total` | Counter | Классифицированных событий записано |
| `mongo_write_errors_total` | Counter | Транзиентные ошибки записи MongoDB |
| `classifier_processed_total` | Counter | Событий подано на классификатор |
| `classifier_failed_total` | Counter | Классификатор вернул nil (пустой запрос) |
| `classifier_latency_seconds` | Histogram | Время классификации одного события |
| `hot_storage_events_added_total` | Counter | Событий добавлено в aggregator (не дублей) |
| `hot_storage_queries_total` | Gauge | Уникальных запросов в окне прямо сейчас |
| `hot_storage_buckets_total` | Gauge | Непустых секундных бакетов в кольце |
| `hot_storage_dedup_size` | Gauge | Размер dedupSet |
| `anti_abuse_capped_total` | Counter | Вкладов акторов, срезанных по лимиту |
| `anti_abuse_suppressed_total` | Counter | Запросов подавлено anomaly-фильтром |
| `trend_snapshot_generated_total` | Counter | Попыток сборки снимка |
| `trend_snapshot_persisted_total` | Counter | Снимков успешно сохранено в MongoDB |
| `trend_snapshot_persist_errors_total` | Counter | Ошибок сохранения (деградированный режим) |
| `trend_snapshot_rebuild_duration_seconds` | Histogram | Полное время сборки + swap снимка |
| `trend_snapshot_age_seconds` | Gauge | Возраст текущего снимка (GaugeFunc) |
| `trend_snapshot_items` | Gauge | Число позиций в живом снимке |
| `trend_top_requests_total` | Counter | Запросов GET /v1/trends |
| `trend_top_request_duration_seconds` | Histogram | Задержка GET /v1/trends |
| `http_requests_total` | CounterVec | Все HTTP запросы {method, path, status} |
| `http_request_duration_seconds` | HistogramVec | Задержка HTTP {method, path} |
| `stoplist_rules_total` | Gauge | Активных правил в стоп-листе |
| `stoplist_filtered_queries_total` | Counter | Запросов отфильтровано стоп-листом при сборке снимка |

---

## Нагрузочное тестирование

```bash
# Шаг 1: поднять стек и наполнить данными
make up
make produce     # 1000 событий/с в фоне

# Шаг 2: через 10–15 секунд снимок появится
curl http://localhost:8080/ready | jq .components.snapshot

# Шаг 3: нагрузочный тест (необходим hey: brew install hey)
make load-test
# hey -n 200000 -c 300 -q 0 'http://localhost:8080/v1/trends?limit=10'
```

**Пример результата (Intel Core i7-7700HQ, MacBook Pro):**

```
Summary:
  Total:        2.3 secs
  Slowest:      12.1 ms
  Fastest:       0.1 ms
  Average:       0.4 ms
  Requests/sec: 86,956

Latency distribution:
  10% in 0.2 ms
  25% in 0.3 ms
  50% in 0.4 ms
  75% in 0.5 ms
  90% in 0.7 ms
  95% in 0.9 ms   ← p95 < 1 ms
  99% in 1.4 ms   ← p99 < 2 ms
```

**Go benchmarks (встроенные, без сетевого стека):**

```
BenchmarkGetSnapshot-8            1,000,000,000    0.26 ns/op    0 B/op    0 allocs/op
BenchmarkAddEvent-8                   5,041,934     785 ns/op   85 B/op    5 allocs/op
BenchmarkAddEvent_Dedup-8            15,623,604     240 ns/op    0 B/op    0 allocs/op
BenchmarkBuildSnapshot-8                  3,759    1.25 ms/op  540 KB     2024 allocs/op
BenchmarkQuery_ASCII-8                8,807,086     418 ns/op   48 B/op    2 allocs/op
BenchmarkQuery_Cyrillic-8             1,000,000    3.27 µs/op  128 B/op    2 allocs/op
BenchmarkClassify_Short-8             5,475,411     672 ns/op  388 B/op    6 allocs/op
```

**Целевые SLA:**

| Метрика | Цель |
|---|---|
| GET /v1/trends p95 | < 50 ms |
| GET /v1/trends p99 | < 100 ms |
| Event-to-top freshness p95 | < `SNAPSHOT_INTERVAL` + 3 s |
| Snapshot interval | 500 ms – 30 s (настраивается) |

---

## Переменные окружения

| Переменная          | По умолчанию                                        | Описание                                          |
|---------------------|-----------------------------------------------------|---------------------------------------------------|
| `HTTP_ADDR`         | `:8080`                                             | Адрес HTTP-сервера                                |
| `KAFKA_BROKERS`     | `localhost:9092`                                    | Брокеры Kafka (через запятую)                     |
| `KAFKA_RAW_TOPIC`   | `search.events.raw`                                 | Топик с сырыми событиями                          |
| `KAFKA_GROUP_ID`    | `trend-service`                                     | Consumer group ID                                 |
| `MONGO_URI`         | `mongodb://localhost:27017`                         | MongoDB URI                                       |
| `MONGO_DATABASE`    | `trend_service`                                     | Название базы данных MongoDB                      |
| `POSTGRES_DSN`      | `postgres://trend:trend@localhost:5432/trend?sslmode=disable` | PostgreSQL DSN              |
| `WINDOW_SECONDS`    | `300`                                               | Длина скользящего окна в секундах                 |
| `SNAPSHOT_INTERVAL` | `30s`                                               | Частота пересборки снимка (e.g. `10s`, `30s`)     |
| `TOP_K`             | `100`                                               | Размер предвычисленного снимка                    |
| `ACTOR_QUERY_LIMIT` | `5`                                                 | Лимит вклада одного актора в score за окно        |
