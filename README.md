# Інформаційна система моніторингу роботи бази даних

Система постійно генерує навантаження на базу даних PostgreSQL, збирає метрики роботи СУБД і застосунків
через **Prometheus**, зберігає їх у вбудованій часовій БД Prometheus (TSDB) і показує в **Grafana**.
Логи збирає **Grafana Loki**, трейси — **Grafana Tempo**. Сервіси обмінюються подіями через **RabbitMQ**.
Доступ до системи мають лише авторизовані користувачі: перевіряє їх власний **сервер авторизації (Python + SQLite + JWT)**.

## Відповідність вимогам

| № | Вимога | Реалізація |
|---|--------|------------|
| 0 | СУБД у Docker-контейнері | `postgres:16-alpine`, схема і початкові дані в [db/init.sql](db/init.sql) |
| 1 | Генерація та оновлення даних у БД | Python 3, сервіс [generator](services/generator/main.py) (psycopg 3): клієнти, замовлення, зміна статусів, скасування, поповнення складу, аналітичні запити, навмисні помилки |
| 2 | Збір даних | Prometheus ([prometheus.yml](prometheus/prometheus.yml)) + `postgres-exporter` + метрики `prometheus_client` у кожному сервісі |
| 3 | Зберігання даних | Prometheus TSDB (volume `prometheus_data`, термін зберігання `PROMETHEUS_RETENTION`) |
| 4 | Відображення | Grafana з автоматично підключеними джерелами даних і 3 дашбордами ([grafana/](grafana/)) |
| 5 | Логи | Grafana Loki: сервіси надсилають JSON-логи з `trace_id` ([shared/obs.py](shared/obs.py)) |
| 6 | Трейси | Grafana Tempo: OpenTelemetry SDK, автоінструментування psycopg і FastAPI, контекст трейсу передається через RabbitMQ |
| 7 | Авторизація | [services/auth](services/auth/app.py): FastAPI + SQLite, PBKDF2-хеші паролів, JWT, ролі `admin`/`viewer`, блокування після 5 невдалих спроб, журнал входів |
| 8 | Контейнеризація | Docker Compose, 11 контейнерів ([docker-compose.yml](docker-compose.yml)) |
| 9 | Обмін повідомленнями | RabbitMQ: generator публікує події `order.*` у topic-exchange `shop.events`, [consumer](services/consumer/main.py) записує їх у таблицю `event_log` |

## Архітектура

```mermaid
flowchart LR
    user([Користувач]) -->|:8080| nginx[nginx gateway]
    nginx -->|auth_request /verify| auth[Сервер авторизації<br/>FastAPI + SQLite]
    nginx -->|X-WEBAUTH-USER| grafana[Grafana]
    nginx -->|тільки admin| prom[Prometheus + TSDB]

    gen[generator<br/>Python] -->|SQL| pg[(PostgreSQL)]
    gen -->|order.*| mq[[RabbitMQ]]
    mq --> cons[consumer<br/>Python]
    cons -->|INSERT event_log| pg

    exp[postgres-exporter] --> pg
    prom -->|scrape| exp & gen & cons & auth & mq

    gen & cons & auth -->|логи| loki[Loki]
    gen & cons & auth -->|OTLP трейси| tempo[Tempo]
    tempo -->|service graph метрики| prom

    grafana --> prom & loki & tempo
```

Назовні відкритий лише порт **8080** (nginx). Grafana, Prometheus, Loki, Tempo і RabbitMQ доступні
тільки у внутрішній мережі Docker. Кожен запит до `/grafana/` і `/prometheus/` nginx спершу перевіряє
через `auth:8000/verify`. Без дійсного JWT користувача перенаправляє на сторінку входу. Grafana працює
в режимі `auth.proxy` і бере ім'я та роль користувача з заголовків, які виставляє nginx.

### Сервіси

| Контейнер | Призначення | Порт (внутрішній) |
|-----------|-------------|-------------------|
| `postgres` | СУБД, БД `shop` | 5432 (також `127.0.0.1:5432` на хості) |
| `postgres-exporter` | метрики PostgreSQL для Prometheus | 9187 |
| `rabbitmq` | брокер повідомлень + плагін `rabbitmq_prometheus` | 5672, 15692 |
| `generator` | генерує дані в БД, публікує події | 8001 (`/metrics`) |
| `consumer` | обробляє події з черги `order_events` | 8002 (`/metrics`) |
| `auth` | сервер авторизації | 8000 |
| `prometheus` | збір і зберігання метрик, правила алертів | 9090 |
| `loki` | зберігання логів | 3100 |
| `tempo` | зберігання трейсів, генерація service graph | 3200, 4317, 4318 |
| `grafana` | візуалізація | 3000 |
| `gateway` | nginx, єдина точка входу | **8080 → 80** |

## Запуск

Потрібен Docker Desktop (або Docker Engine) з Docker Compose v2.

```bash
git clone https://github.com/fffooocus/db-monitoring-system.git
cd db-monitoring-system
cp .env.example .env        # за бажанням змініть паролі та JWT_SECRET
docker compose up -d --build
```

Через 30–60 секунд відкрийте **http://localhost:8080** і увійдіть:

| Логін | Пароль | Роль |
|-------|--------|------|
| `admin` | `admin12345` | адміністратор: Grafana (Admin), Prometheus, керування користувачами |
| `viewer` | `viewer12345` | лише перегляд дашбордів Grafana |

> Початкові користувачі створюються з `.env` під час першого запуску. Перед демонстрацією змініть паролі та `JWT_SECRET`.

Зупинка: `docker compose down`. Повне очищення разом з даними: `docker compose down -v`.

### Автоматична перевірка

Скрипт [scripts/smoke-test.sh](scripts/smoke-test.sh) перевіряє всі компоненти: авторизацію і ролі, цілі
Prometheus, метрики дашбордів, Grafana, логи в Loki, трейси в Tempo, дані в БД і обробку черги.

```bash
docker compose up -d --build
bash scripts/smoke-test.sh
```

Той самий тест запускається в GitHub Actions після кожного пушу (вкладка **Actions**).

## Що подивитися в Grafana

Папка **«Моніторинг БД»**:

1. **PostgreSQL — стан СУБД**: доступність, з'єднання, розмір БД, cache hit ratio, транзакції та відкати,
   операції з рядками, блокування, deadlock-и, живі й «мертві» рядки, послідовні та індексні сканування.
2. **Застосунок: операції з БД і обмін повідомленнями** (домашній дашборд): швидкість і помилки операцій
   за типом, p95 тривалості, виручка, замовлення за статусами, потік повідомлень RabbitMQ, затримка доставки,
   спроби входу, доступність усіх сервісів.
3. **Логи (Loki) та трейси (Tempo)**: логи з фільтрами за сервісом, рівнем і текстом, графік рівнів логів,
   останні трейси, трейси з помилками, карта сервісів (Service Graph).

**Зв'язок логів і трейсів.** Розгорніть запис логу й натисніть **«Відкрити трейс»**: відкриється трейс цієї операції.
З трейсу можна перейти назад до логів через кнопку **Logs for this span**. Один трейс показує весь шлях:
`generator: operation create_order → SQL-запити → publish order.created → consumer: consume → INSERT event_log`.

### Приклади запитів

PromQL (Explore → Prometheus):
```promql
sum by (operation) (rate(app_db_operations_total{status="error"}[5m]))
histogram_quantile(0.95, sum by (le, operation) (rate(app_db_operation_duration_seconds_bucket[5m])))
pg_stat_user_tables_n_live_tup{datname="shop"}
```

LogQL (Explore → Loki):
```logql
{job="python-app", level="ERROR"}
{service="generator"} | json | operation="invalid"
sum by (service) (count_over_time({job="python-app"}[5m]))
```

TraceQL (Explore → Tempo):
```traceql
{resource.service.name="generator" && name="operation create_order"}
{status = error}
{span.messaging.rabbitmq.routing_key="order.created"} >> {resource.service.name="consumer"}
```

## API сервера авторизації

Крім браузерного входу (cookie), можна отримати JWT для програмного доступу:

```bash
TOKEN=$(curl -s -X POST http://localhost:8080/auth/api/token \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin12345"}' | jq -r .access_token)

curl -H "Authorization: Bearer $TOKEN" http://localhost:8080/auth/api/me
curl -H "Authorization: Bearer $TOKEN" http://localhost:8080/auth/api/users          # тільки admin
curl -H "Authorization: Bearer $TOKEN" "http://localhost:8080/prometheus/api/v1/query?query=pg_up"
```

| Метод | Шлях | Опис |
|-------|------|------|
| GET/POST | `/auth/login` | форма входу / вхід (встановлює cookie `access_token`) |
| GET | `/auth/logout` | вихід |
| GET | `/auth/verify` | перевірка токена (для nginx `auth_request`) |
| POST | `/auth/api/token` | отримати JWT |
| GET | `/auth/api/me` | інформація про поточного користувача |
| GET | `/auth/api/users` | список користувачів (admin) |
| POST | `/auth/admin/users` | створити користувача (admin) |
| GET | `/auth/docs` | Swagger UI |

Захист: паролі зберігаються як PBKDF2-SHA256 (200 000 ітерацій, сіль), токени підписуються HS256 і діють
`JWT_TTL_MINUTES` хвилин, cookie має прапорці `HttpOnly` і `SameSite=Lax`, після 5 невдалих спроб вхід
блокується на 5 хвилин. Деактивований користувач втрачає доступ одразу, навіть із чинним токеном.

## Алерти

У [prometheus/alerts.yml](prometheus/alerts.yml) задано правила: `PostgresDown`, `HighDbErrorRate`,
`SlowDbOperations`, `TooManyConnections`, `LowCacheHitRatio`, `ServiceDown`, `RabbitMQBacklog`,
`ConsumerErrors`, `BruteForceSuspected`. Їхній стан видно в Prometheus → **Alerts** (`/prometheus/alerts`).

## Сценарії для демонстрації

* **Падіння СУБД:** `docker compose stop postgres`. На дашборді PostgreSQL з'явиться `DOWN`, у логах помилки
  з'єднання, через 30 с спрацює алерт `PostgresDown`. Повернути: `docker compose start postgres`.
* **Затримка обробки черги:** `docker compose stop consumer`. Зростає кількість повідомлень у черзі RabbitMQ.
  Після `docker compose start consumer` черга розбирається, а на графіку видно затримку доставки.
* **Підбір пароля:** кілька разів увійдіть з неправильним паролем. Вхід заблокується, на графіку «Спроби входу»
  з'являться `failure`/`locked`, спрацює `BruteForceSuspected`.
* **Підвищене навантаження:** `GENERATOR_INTERVAL=0.05 docker compose up -d generator`.

## Структура репозиторію

```
.
├── docker-compose.yml
├── .env.example
├── db/init.sql                         # схема БД і початкові дані
├── services/
│   ├── auth/        (app.py, Dockerfile)   # сервер авторизації
│   ├── generator/   (main.py, Dockerfile)  # генерація даних, publisher
│   └── consumer/    (main.py, Dockerfile)  # consumer RabbitMQ
├── shared/obs.py                       # логи → Loki, трейси → Tempo
├── nginx/nginx.conf                    # gateway з auth_request
├── scripts/smoke-test.sh               # автоматична перевірка всієї системи
├── prometheus/  (prometheus.yml, alerts.yml)
├── loki/config.yml
├── tempo/tempo.yml
├── rabbitmq/enabled_plugins
└── grafana/
    ├── provisioning/  (datasources, dashboards)
    └── dashboards/    (pg-overview.json, app-overview.json, logs-traces.json)
```
