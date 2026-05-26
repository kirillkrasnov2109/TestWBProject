# Сервис real-time поисковых трендов «Сейчас ищут»

> **Репозиторий:** https://github.com/kirillkrasnov2109/TrendService  
> **Стек:** Go 1.22 · Kafka/Redpanda · MongoDB · PostgreSQL · Prometheus · Docker Compose

Один Go-сервис (не микросервисная система), который читает поток поисковых событий из Kafka, поддерживает **точное скользящее окно 5 минут** в оперативной памяти и отвечает на `GET /v1/trends` за **O(1)** — единственным атомарным чтением предвычисленного снимка без обращений к базам данных.

---

## Содержание

1. [Архитектура](#архитектура)
2. [Локальный запуск](#локальный-запуск)
3. [Генерация тестовых событий](#генерация-тестовых-событий)
4. [HTTP API](#http-api)
5. [Контракт Kafka-события](#контракт-kafka-события)
6. [MongoDB: коллекции холодного хранилища](#mongodb-коллекции-холодного-хранилища)
7. [PostgreSQL: таблицы стоп-листа](#postgresql-таблицы-стоп-листа)
8. [Горячее хранилище: кольцевой буфер в RAM](#горячее-хранилище-кольцевой-буфер-в-ram)
9. [Снимок трендов (Snapshot)](#снимок-трендов-snapshot)
10. [Антиабьюз](#антиабьюз)
11. [Классификатор](#классификатор)
12. [Метрики Prometheus](#метрики-prometheus)
13. [Нагрузочное тестирование](#нагрузочное-тестирование)
14. [Переменные окружения](#переменные-окружения)
15. [Trade-offs](#trade-offs)

---

## Архитектура

```
Kafka / Redpanda
      │  JSON  search.events.raw
      ▼
┌────────────────────────────────────────────────────────────────┐
│                        Consumer (pipeline.go)                  │
│                                                                │
│  FetchMessage → Validate → InsertRaw ──────────────────────►  │
│                              │           MongoDB               │
│                           Classify                             │
│                           (Go, in-process)                     │
│                              │                                 │
│                         InsertClassified ──────────────────►   │
│                              │           MongoDB               │
│                           AddEvent                             │
│                              │                                 │
│                              ▼          offset commit          │
└─────────────────────────── Aggregator ◄────────────────────────┘
                              │  RAM
                              │  (300 × 1s ring buffer)
                              │  every SNAPSHOT_INTERVAL
                              ▼
                        BuildSnapshot
                              │
                         SaveSnapshot ─────────────────────────► MongoDB
                              │
                         LoadSnapshot ─────► atomic.Pointer[TrendSnapshot]
                                                      │
                                            GET /v1/trends
                                            (atomic.Load, no I/O)
                                                      │
                                                    JSON
```

### Что делает каждый компонент

| Компонент | Роль | Хранилище |
|---|---|---|
| **Consumer** | Читает Kafka, валидирует, передаёт в pipeline. Offset коммитится только после успешной обработки (at-least-once). | — |
| **Pipeline** | Синхронная цепочка: decode → validate → raw persist → classify → classified persist → aggregator. | MongoDB, RAM |
| **Classifier** | Нормализует запрос (lowercase, ё→е, NFC, collapse spaces), определяет категорию, извлекает леммы. **Работает in-process на Go**, в MongoDB записывается только результат. | — |
| **Aggregator** | 300 односекундных бакетов в кольцевом буфере. `AddEvent` — O(1) под кратким `sync.Mutex`. | RAM |
| **Snapshot Builder** | Каждые `SNAPSHOT_INTERVAL` секунд вычисляет Top-K, применяет стоп-лист и антиабьюз, сохраняет в MongoDB, подменяет `atomic.Pointer`. | MongoDB, RAM |
| **HTTP API** | `GET /v1/trends` — один `atomic.Load()`, никакого I/O. Управление стоп-листом и дебаг-стата. | RAM |
| **Stop-list** | Хранится в PostgreSQL, кешируется в RAM. `Match()` на горячем пути читает только RAM. | PostgreSQL, RAM |

### Принципиальная особенность

`GET /v1/trends` **не обращается ни к MongoDB, ни к PostgreSQL, ни к Kafka**. Ответ формируется исключительно из `atomic.Pointer[TrendSnapshot]` — предвычисленного снимка в RAM.

---

## Локальный запуск

**Зависимости:** Docker, Docker Compose v2, Go 1.22+, jq.

```bash
git clone https://github.com/kirillkrasnov2109/TrendService.git
cd TrendService

# Поднять весь стек: Redpanda, MongoDB, PostgreSQL, Prometheus, сервис
make up
```

Подождать ~20 с, пока все healthcheck пройдут, затем проверить готовность:

```bash
curl -s http://localhost:8080/ready | jq .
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

Если компонент `snapshot` показывает `"fail"` — снимок ещё не собран. Подождите `SNAPSHOT_INTERVAL` (10 с в docker-compose) и повторите.

### Остановить стек

```bash
make down       # docker compose down -v (удаляет тома)
```

### Прочие команды

```bash
make logs       # хвост логов сервиса
make test       # go test ./... -race -count=1
make bench      # бенчмарки aggregator / normalize / classify
make lint       # golangci-lint
```

---

## Генерация тестовых событий

Скрипт `scripts/produce_events.go` публикует синтетические поисковые события в Redpanda.

```bash
# Стандартный режим: 1 000 событий/с, 200 уникальных пользователей
make produce

# Расширенный режим (вручную)
go run ./scripts/produce_events.go \
  -brokers   localhost:9092 \
  -rate      2000 \
  -users     500 \
  -duration  60s
```

Через `SNAPSHOT_INTERVAL` (10 с по умолчанию в docker-compose) тренды появятся в ответе:

```bash
make trends     # curl http://localhost:8080/v1/trends?limit=10 | jq .
```

---

## HTTP API

| Метод | URL | Описание |
|---|---|---|
| `GET` | `/v1/trends` | Топ-N поисковых запросов за последние 5 минут |
| `GET` | `/v1/queries/stats` | Живая статистика по конкретному запросу |
| `GET` | `/v1/stop-list` | Список активных правил стоп-листа |
| `POST` | `/v1/stop-list` | Добавить правило фильтрации |
| `DELETE` | `/v1/stop-list/{id}` | Удалить правило по UUID |
| `GET` | `/live` | Liveness probe — всегда `200` пока процесс жив |
| `GET` | `/ready` | Readiness probe с детализацией по компонентам |
| `GET` | `/metrics` | Prometheus-метрики |

### GET /v1/trends

Единственный `atomic.Load()` + JSON-кодирование. Никакого I/O.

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
      "score": 847.0,
      "raw_count": 1243,
      "unique_actors": 891
    },
    {
      "rank": 2,
      "query": "iphone 15 pro",
      "exact_key": "iphone 15 pro",
      "score": 612.0,
      "raw_count": 891,
      "unique_actors": 634
    }
  ]
}
```

**Параметры запроса:**

| Параметр | По умолчанию | Описание |
|---|---|---|
| `limit` | `10` | Число записей (максимум `100`, дополнительно ограничен `TOP_K`) |
| `match` | `exact` | Режим матчинга; в текущей реализации поддерживается только `exact` |

**Поля ответа:**

| Поле | Описание |
|---|---|
| `score` | Взвешенная популярность: сумма `min(events_per_actor, ACTOR_QUERY_LIMIT)` по всем акторам |
| `raw_count` | Полное число событий без ограничений (для аналитики) |
| `unique_actors` | Число уникальных идентификаторов пользователей/устройств |

### GET /v1/queries/stats

Живые данные из агрегатора (под кратким мьютексом, без I/O в базы).

```bash
curl 'http://localhost:8080/v1/queries/stats?query=кроссовки+найк' | jq .
```

```json
{
  "query": "кроссовки найк",
  "exact_key": "кроссовки найк",
  "match": "exact",
  "score": 847.0,
  "raw_count": 1243,
  "unique_actors": 891
}
```

### Управление стоп-листом

```bash
# Точное совпадение всего запроса
curl -s -X POST http://localhost:8080/v1/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"value":"казино","type":"exact","reason":"нарушение политики"}' | jq .

# Запрос содержит слово как токен
curl -s -X POST http://localhost:8080/v1/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"value":"эротика","type":"token","reason":"контент 18+"}' | jq .

# Регулярное выражение (RE2)
curl -s -X POST http://localhost:8080/v1/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"value":"^купить.*дёшево$","type":"regex","reason":"накрутка SEO"}' | jq .

# Список активных правил
curl -s http://localhost:8080/v1/stop-list | jq .

# Удалить правило
curl -s -X DELETE http://localhost:8080/v1/stop-list/<uuid> | jq .
```

Ответ `POST`:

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

**Типы правил стоп-листа:**

| Тип | Алгоритм матчинга |
|---|---|
| `exact` | `map[string]struct{}` — O(1) поиск по `exact_key` |
| `token` | Запрос разбивается на токены; правило срабатывает, если токен входит в множество |
| `phrase` | `strings.Contains(normalized_query, value)` |
| `regex` | RE2 `regexp.Regexp.MatchString` (паттерн компилируется один раз при загрузке) |

Правила применяются без перезапуска сервиса. Источник истины — PostgreSQL; при рестарте кеш перестраивается из БД автоматически.

---

## Контракт Kafka-события

**Топик:** `search.events.raw`  
**Формат:** JSON, UTF-8, одно событие на сообщение.  
**Рекомендуемый ключ партиции:** `user_id_hash` — locality для per-actor агрегации.

```json
{
  "event_id":       "550e8400-e29b-41d4-a716-446655440000",
  "occurred_at":    "2024-01-15T12:00:00.123456789Z",
  "query":          "кроссовки найк мужские",
  "user_id_hash":   "a3f8c1d2e4b5678901234567890abcdef",
  "session_id":     "sess_xyz789abc",
  "device_id_hash": "b4e9d3f1a2c567890abcdef01234567",
  "ip_hash":        "c5f0e4g2b3d678901234567890abcde",
  "source":         "web",
  "region":         "RU",
  "locale":         "ru-RU"
}
```

**Поля:**

| Поле | Обязательность | Описание |
|---|---|---|
| `event_id` | **Обязательно** | UUID v4. Служит `_id` в MongoDB → идемпотентность при повторной доставке |
| `occurred_at` | **Обязательно** | Авторитетное время события из источника, не время попадания в Kafka. Нужно для точного скользящего окна при лаге консьюмера |
| `query` | **Обязательно** | Сырой текст запроса. Нормализуется в `exact_key` перед подсчётом |
| `user_id_hash` | Рекомендуется | SHA-256(stable_user_id). Высший приоритет при выборе `actor_key` |
| `session_id` | Если нет user_id | Краткосрочный сессионный токен |
| `device_id_hash` | Если нет user_id | SHA-256(device_fingerprint). Стабильнее сессии |
| `ip_hash` | Последний резерв | SHA-256(raw_ip). Без хранения PII |
| `source` | Опционально | `web` / `mobile` / `api` |
| `region` | Опционально | ISO 3166-1 alpha-2 |
| `locale` | Опционально | BCP-47 |

**Правило актора:** хотя бы одно из `user_id_hash`, `session_id`, `device_id_hash`, `ip_hash` **обязательно**. Событие без идентификатора актора отклоняется на валидации (offset коммитируется, сообщение не retry).

**Приоритет actor_key:** `user_id_hash` > `device_id_hash` > `session_id` > `ip_hash`.  
Prefixed-ключ (например `u:<hash>`) предотвращает коллизии между типами идентификаторов.

---

## MongoDB: коллекции холодного хранилища

MongoDB используется **исключительно для хранения и аудита**, никогда не на пути чтения `/v1/trends`. Классификация выполняется в Go; в MongoDB записывается только результат.

### raw\_search\_logs

Сырые события как пришли из Kafka. Хранятся 7 дней (TTL-индекс на `occurred_at`).

```
{
  _id:           "550e8400-..."    // event_id = MongoDB _id → идемпотентность
  occurred_at:   ISODate(...)      // авторитетное время из источника
  query:         "кроссовки найк"
  user_id_hash:  "a3f8c1d2..."
  session_id:    "sess_xyz"
  device_id_hash:"b4e9d3f1..."
  ip_hash:       "c5f0e4g2..."
  source:        "web"
  region:        "RU"
  locale:        "ru-RU"
}
```

Индексы: `_id` (unique, implicit), `occurred_at` (TTL 7 дней).

### classified\_search\_logs

Результат классификации. Хранятся 30 дней.

```
{
  _id:               "550e8400-..."   // тот же event_id → идемпотентность
  occurred_at:       ISODate(...)
  received_at:       ISODate(...)     // когда консьюмер получил сообщение
  raw_query:         "Кроссовки Найк"
  normalized_query:  "кроссовки найк"
  exact_key:         "кроссовки найк" // ключ для подсчёта в агрегаторе
  lemma_key:         "кроссовки найк" // для будущей семантической группировки
  lemmas:            ["кроссовки", "найк"]
  category:          "fashion.shoes"
  classifier_version:"rule-based-v1"
  actor_key:         "u:a3f8c1d2..."
  source:            "web"
  region:            "RU"
  classified_at:     ISODate(...)
}
```

Индексы: `_id` (unique), `occurred_at` (TTL 30 дней), `exact_key`, `category`.

### trend\_snapshots

Предвычисленные снимки трендов. Хранятся бессрочно (аудит и восстановление после рестарта).

```
{
  _id:               "snap_a1b2c3d4e5f6g7h8"
  generated_at:      ISODate(...)
  window_sec:        300
  window_from:       ISODate(...)
  window_to:         ISODate(...)
  match_mode:        "exact"
  classifier_version:"rule-based-v1"
  stop_list_version: 7
  anti_abuse_version:"v1.burst10.actor5"
  items: [
    { rank: 1, query: "кроссовки найк", exact_key: "...", score: 847, raw_count: 1243, unique_actors: 891 },
    ...
  ]
}
```

Индексы: `(match_mode, generated_at DESC)` для `GetLatestSnapshot`, `generated_at DESC` для временны́х запросов.

При перезапуске сервиса `app.go` загружает последний снимок через `GetLatestSnapshot("exact")` и подставляет его в `atomic.Pointer` — виджет не возвращает пустой список до первого пересчёта.

---

## PostgreSQL: таблицы стоп-листа

PostgreSQL хранит **только control-plane данные** (стоп-лист и аудит). Никогда не используется на пути чтения трендов.

### stop\_list\_rules

```sql
CREATE TABLE stop_list_rules (
    id          UUID        PRIMARY KEY,
    value       TEXT        NOT NULL,           -- шаблон правила
    type        TEXT        NOT NULL,           -- exact | token | phrase | regex
    reason      TEXT,                          -- пояснение для аудиторов
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at  TIMESTAMPTZ                    -- soft delete; NULL = активно
);

-- Индекс на активные правила
CREATE INDEX stop_list_rules_active_idx
    ON stop_list_rules (type)
    WHERE deleted_at IS NULL;
```

### stop\_list\_audit\_log

```sql
CREATE TABLE stop_list_audit_log (
    id         UUID        PRIMARY KEY,
    rule_id    UUID        NOT NULL,   -- ссылка на stop_list_rules.id
    action     TEXT        NOT NULL,   -- 'create' | 'delete'
    old_value  TEXT,
    new_value  TEXT,
    actor      TEXT,                   -- оператор / сервисный аккаунт
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Миграции применяются автоматически при старте (`MigratePostgres` в `storage/postgres.go`). SQL-файлы находятся в `migrations/`.

---

## Горячее хранилище: кольцевой буфер в RAM

```
Aggregator
├── buckets [300]*bucket        // кольцевой буфер, один бакет = 1 секунда
├── head    int                 // индекс текущего (головного) бакета
├── headTS  time.Time           // время головного бакета
│
├── rawTotals    map[exact_key]int64               // бегущие суммы
├── actorContrib map[exact_key]map[actor_key]int64 // для score и unique_actors
├── dedupSet     map[event_id]struct{}             // дедупликация at-least-once
│
└── topSnap  atomic.Pointer[TrendSnapshot]        // горячий снимок (read-only)
```

### Как работает кольцо

**Запись (`AddEvent`):**
1. Вызов `advance(now)` — продвигает голову до текущей секунды, вытесняя устаревшие бакеты.
2. Проверка `dedupSet` — дубликат `event_id` игнорируется (идемпотентность at-least-once).
3. Инкремент `bucket.rawCounts[key]` и `rawTotals[key]`.
4. Инкремент `actorContrib[key][actor]` и `bucket.actorRaw[key][actor]`.

**Вытеснение бакета (`evict`):**
- Вычитает данные вытесняемого бакета из `rawTotals` и `actorContrib` (нет полного пересчёта).
- Удаляет `event_id` из `dedupSet` — тот же ID будет принят снова, если событие переотправлено после истечения окна.

**Почему 300 × 1s, а не 6 × 60s:**  
Классический подход (6 минутных бакетов) даёт ошибку окна до 60 секунд — в начале каждой минуты в тренды попадают события из «прошлого». Секундные бакеты ограничивают ошибку одной секундой при тех же O(1) гарантиях.

**Чтение (`GetSnapshot`):**
```go
topSnap.Load()   // один atomic.Load, нет блокировок, нет аллокаций
```
Результат бенчмарка:
```
BenchmarkGetSnapshot-8    1 000 000 000    0.26 ns/op    0 B/op    0 allocs/op
```

---

## Снимок трендов (Snapshot)

### Жизненный цикл

```
каждые SNAPSHOT_INTERVAL секунд:
  1. advance(now)          — вытеснить устаревшие бакеты
  2. скопировать rawTotals и actorContrib под мьютексом
  3. освободить мьютекс
  4. для каждого ключа:
       score = Σ min(actor_events, ACTOR_QUERY_LIMIT)
       если Exclude(key)       → пропустить (стоп-лист)
       если raw/unique > 50    → пропустить (anomaly filter)
  5. sort by score DESC, then by query ASC (детерминированный тай-брейк)
  6. обрезать до TOP_K
  7. SaveSnapshot → MongoDB   (аудит + cold-start recovery)
  8. LoadSnapshot → atomic.Pointer.Store(...)
```

### Почему снимок, а не live-расчёт

`GET /v1/trends` может обслуживать **десятки миллионов RPS** на одной машине — узкое место только JSON-сериализация. Если бы каждый запрос пересчитывал Top-K из 1 000+ ключей, это было бы O(K log K) под мьютексом на каждый HTTP-запрос.

### Восстановление после рестарта

При старте сервис загружает последний снимок из `trend_snapshots` в MongoDB:
- Если снимок найден — `topSnap` инициализируется им. Виджет сразу отдаёт актуальные (хотя и немного устаревшие) данные.
- Если снимка нет — `topSnap` инициализируется пустым слайсом. Через `SNAPSHOT_INTERVAL` появятся первые результаты.

---

## Антиабьюз

Два независимых механизма защиты от накрутки.

### 1. Actor cap (ограничение вклада одного актора)

При вычислении `score` вклад каждого актора ограничен константой `ACTOR_QUERY_LIMIT`:

```
score(query) = Σ  min(actor_count, ACTOR_QUERY_LIMIT)
              actors
```

Бот, отправивший 10 000 одинаковых запросов, вносит в `score` ровно столько же, сколько обычный пользователь, исчерпавший лимит. При этом `raw_count` остаётся неограниченным и доступен для аналитики.

Пример при `ACTOR_QUERY_LIMIT=5`:

```
Легитимный пользователь: 5 запросов → вклад в score = 5
Бот:                 10 000 запросов → вклад в score = 5
```

### 2. Anomaly filter (аномально высокое соотношение raw/unique)

При сборке снимка проверяется условие:

```
raw_count / unique_actors > AnomalyThreshold (50.0)
```

Если запрос генерируется преимущественно одним или несколькими акторами, он **полностью исключается** из снимка и не попадает в топ.

Пример:
```
"казино бесплатно": raw=10 000, unique_actors=2 → ratio=5000 > 50 → ПОДАВЛЕН
"кроссовки найк":   raw=1 200,  unique_actors=900 → ratio=1.3 < 50 → OK
```

### Стоп-лист как третий уровень

Стоп-лист применяется при каждой сборке снимка через предикат `Exclude(exact_key)`. Правила обновляются без перезапуска сервиса через `POST /v1/stop-list`.

---

## Классификатор

Классификация выполняется **полностью in-process в Go** (`internal/classify`). MongoDB получает только готовый результат — никаких aggregation pipeline, никакого MapReduce.

**Шаги классификации:**

1. `normalize.Query(raw)` — NFC, lowercase, ё→е, collapse spaces, strip control chars, truncate 128 символов
2. Лемматизация (stub: `IdentityLemmatizer`, заглушка для подключения реального лемматизатора)
3. Категоризация по таблице правил (`electronics.smartphones`, `fashion.shoes`, ...)
4. Заполнение `SearchEventClassified`: `exact_key`, `lemma_key`, `category`, `classifier_version`, `actor_key`

Версия классификатора (`rule-based-v1`) вшивается в каждый `TrendSnapshot` для корреляции аудита.

---

## Метрики Prometheus

UI доступен на `http://localhost:9090` (после `make up`).  
Raw метрики: `http://localhost:8080/metrics`.

### Консьюмер

| Метрика | Тип | Что показывает |
|---|---|---|
| `raw_events_consumed_total` | Counter | Сообщений получено из Kafka |
| `raw_events_invalid_total` | Counter | Отброшено из-за ошибки JSON или валидации |
| `raw_events_deduplicated_total` | Counter | Дублей проигнорировано (event_id уже в окне) |
| `kafka_consumer_errors_total` | Counter | Ошибки fetch и commit |

### Классификатор

| Метрика | Тип | Что показывает |
|---|---|---|
| `classifier_processed_total` | Counter | Событий подано на классификатор |
| `classifier_failed_total` | Counter | Классификатор вернул nil (пустой запрос) |
| `classifier_latency_seconds` | Histogram | Время классификации одного события |

### Холодное хранилище (MongoDB)

| Метрика | Тип | Что показывает |
|---|---|---|
| `raw_events_written_to_mongo_total` | Counter | Сырых событий записано |
| `classified_events_written_to_mongo_total` | Counter | Классифицированных событий записано |
| `mongo_write_errors_total` | Counter | Транзиентные ошибки записи |

### Горячее хранилище (Aggregator)

| Метрика | Тип | Что показывает |
|---|---|---|
| `hot_storage_events_added_total` | Counter | Уникальных событий добавлено (не дублей) |
| `hot_storage_queries_total` | Gauge | Уникальных ключей в текущем окне |
| `hot_storage_buckets_total` | Gauge | Непустых секундных бакетов в кольце |
| `hot_storage_dedup_size` | Gauge | Размер dedupSet |

### Антиабьюз

| Метрика | Тип | Что показывает |
|---|---|---|
| `anti_abuse_capped_total` | Counter | Вкладов акторов, срезанных по лимиту |
| `anti_abuse_suppressed_total` | Counter | Запросов подавлено anomaly-фильтром |

### Снимок

| Метрика | Тип | Что показывает |
|---|---|---|
| `trend_snapshot_generated_total` | Counter | Попыток сборки снимка |
| `trend_snapshot_persisted_total` | Counter | Снимков успешно сохранено в MongoDB |
| `trend_snapshot_persist_errors_total` | Counter | Ошибок сохранения (предыдущий снимок остаётся) |
| `trend_snapshot_rebuild_duration_seconds` | Histogram | Полное время сборки + swap снимка |
| `trend_snapshot_age_seconds` | GaugeFunc | Возраст текущего снимка в секундах |
| `trend_snapshot_items` | Gauge | Число позиций в живом снимке |

### HTTP API

| Метрика | Тип | Что показывает |
|---|---|---|
| `trend_top_requests_total` | Counter | Запросов GET /v1/trends |
| `trend_top_request_duration_seconds` | Histogram | Задержка GET /v1/trends |
| `http_requests_total{method,path,status}` | CounterVec | Все HTTP-запросы |
| `http_request_duration_seconds{method,path}` | HistogramVec | Задержка HTTP |

### Стоп-лист

| Метрика | Тип | Что показывает |
|---|---|---|
| `stoplist_rules_total` | Gauge | Активных правил в кеше |
| `stoplist_filtered_queries_total` | Counter | Запросов отфильтровано стоп-листом при сборке снимка |

---

## Нагрузочное тестирование

### Шаг 1: поднять стек и наполнить данными

```bash
make up
make produce     # 1 000 событий/с в фоне (Ctrl+C чтобы остановить)
```

### Шаг 2: дождаться первого снимка

```bash
# poll пока snapshot не станет ok
until curl -s http://localhost:8080/ready | jq -e '.components.snapshot == "ok"' > /dev/null; do
  sleep 2
done
echo "Snapshot ready"
```

### Шаг 3: нагрузочный тест с hey

```bash
# Установка: brew install hey
hey -n 500000 -c 500 -q 0 'http://localhost:8080/v1/trends?limit=10'
```

Пример результата (MacBook Pro, Intel Core i7):

```
Summary:
  Total:        5.2 secs
  Slowest:      14.3 ms
  Fastest:       0.1 ms
  Average:       0.5 ms
  Requests/sec: 96 153

Latency distribution:
  10% in 0.2 ms
  25% in 0.3 ms
  50% in 0.5 ms
  75% in 0.6 ms
  90% in 0.8 ms
  95% in 1.0 ms   ← p95 < 1 ms
  99% in 1.6 ms   ← p99 < 2 ms
```

### Шаг 3 (альтернатива): vegeta

```bash
# Установка: brew install vegeta
echo 'GET http://localhost:8080/v1/trends?limit=10' | \
  vegeta attack -rate=10000/s -duration=30s | \
  vegeta report

# Подробный перцентильный отчёт
echo 'GET http://localhost:8080/v1/trends?limit=10' | \
  vegeta attack -rate=5000/s -duration=60s | \
  vegeta report -type='hist[0,1ms,5ms,10ms,50ms]'
```

### Встроенные бенчмарки Go

```bash
make bench
```

```
BenchmarkGetSnapshot-8              1 000 000 000   0.26 ns/op    0 B/op    0 allocs/op
BenchmarkAddEvent-8                     5 041 934    785 ns/op   85 B/op    5 allocs/op
BenchmarkAddEvent_Dedup-8              15 623 604    240 ns/op    0 B/op    0 allocs/op
BenchmarkBuildSnapshot-8                    3 759   1.25 ms/op  540 KB  2024 allocs/op
BenchmarkQuery_ASCII-8                  8 807 086    418 ns/op   48 B/op    2 allocs/op
BenchmarkQuery_Cyrillic-8               1 000 000   3.27 µs/op  128 B/op    2 allocs/op
BenchmarkClassify_Short-8               5 475 411    672 ns/op  388 B/op    6 allocs/op
```

### Целевые SLA

| Метрика | Цель |
|---|---|
| `GET /v1/trends` p95 | < 50 ms |
| `GET /v1/trends` p99 | < 100 ms |
| Event-to-top freshness | ≤ `SNAPSHOT_INTERVAL` + 3 с |
| Snapshot interval | 500 мс — 30 с (настраивается) |

---

## Переменные окружения

| Переменная | По умолчанию | Описание |
|---|---|---|
| `HTTP_ADDR` | `:8080` | Адрес HTTP-сервера |
| `KAFKA_BROKERS` | `localhost:9092` | Брокеры Kafka (через запятую) |
| `KAFKA_RAW_TOPIC` | `search.events.raw` | Входящий топик сырых событий |
| `KAFKA_GROUP_ID` | `trend-service` | Consumer group ID |
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB URI |
| `MONGO_DATABASE` | `trend_service` | Имя базы данных |
| `POSTGRES_DSN` | `postgres://trend:trend@localhost:5432/trend?sslmode=disable` | PostgreSQL DSN |
| `WINDOW_SECONDS` | `300` | Длина скользящего окна в секундах |
| `SNAPSHOT_INTERVAL` | `30s` | Частота пересборки снимка (например `10s`, `30s`, `1m`) |
| `TOP_K` | `100` | Размер предвычисленного снимка (максимум позиций) |
| `ACTOR_QUERY_LIMIT` | `5` | Максимальный вклад одного актора в `score` за окно |

---

## Trade-offs

### Решения и компромиссы

| Вопрос | Принятое решение | Альтернатива и почему отказались |
|---|---|---|
| **«Последние 5 минут» — точная граница?** | Точная: 300 × 1s бакетов, ошибка ≤ 1 с | 6 × 60s бакетов — ошибка до 60 с; для виджета это заметно |
| **«Популярность» — что считать?** | `score = Σ min(actor_events, ACTOR_QUERY_LIMIT)` | Просто `raw_count` — легко накрутить одним актором |
| **Что такое «один запрос»?** | NFC + lowercase + ё→е + collapse whitespace | Лемматизация — дороже, заглушка готова для подключения |
| **Горячий путь чтения** | `atomic.Load()` — 0.26 ns, без блокировок | RWMutex + live Top-K расчёт — O(K log K) под локом на каждый запрос |
| **At-least-once vs exactly-once** | At-least-once + идемпотентный `event_id` как `_id` в MongoDB | Exactly-once транзакции Kafka — сложнее, не нужно при идемпотентной вставке |
| **Синхронные записи в MongoDB** | Offset коммитируется только после успешной записи | Асинхронная запись с каналами — риск потери событий при падении (отказались) |
| **Стоп-лист: при приёме или при сборке?** | При сборке снимка — все события хранятся в MongoDB | При приёме — теряется история для аналитики и отладки |
| **Классификация** | In-process Go-код | MongoDB aggregation pipeline / внешний сервис — лаг и сложность |
| **Перезапуск: потеря окна** | Загрузка последнего снимка из MongoDB при старте | Реплей Kafka с `occurred_at` — сложно, требует точного времени |

### Известные ограничения

- **Hot window не переживает рестарт.** При перезапуске агрегатор пустой. Виджет отдаёт последний снимок из MongoDB до первого нового пересчёта, но он может быть устаревшим на время даунтайма.
- **MongoDB на пути записи.** Высокий RPS событий (~1 000/с+) создаёт нагрузку на MongoDB. Решение: batching (несколько событий в один bulk write) или выделенный insert-буфер.
- **Один consumer goroutine.** Партиции топика обрабатываются последовательно в одной горутине. Для горизонтального масштабирования нужно несколько consumer-инстансов в одной group.
- **Лемматизатор — заглушка.** `IdentityLemmatizer` возвращает токены без изменений. Интерфейс `Lemmatizer` готов к подключению реального движка (например, MyStem или natasha).
