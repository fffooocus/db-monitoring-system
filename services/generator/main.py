"""Генератор навантаження на БД.

Імітує роботу інтернет-магазину: реєструє клієнтів, створює й оновлює
замовлення, поповнює склад, виконує аналітичні запити та іноді «помилкові»
операції. Кожна операція:
  * вимірюється метриками Prometheus (кількість, тривалість, помилки);
  * пишеться в лог (Loki) з trace_id;
  * виконується всередині спану OpenTelemetry (Tempo);
  * за потреби публікує подію в RabbitMQ (з контекстом трасування в заголовках).
"""
import json
import logging
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

import pika
import psycopg
from opentelemetry import propagate, trace
from opentelemetry.instrumentation.psycopg import PsycopgInstrumentor
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from obs import log_fields, setup_logging, setup_tracing

tracer = setup_tracing()
setup_logging()
PsycopgInstrumentor().instrument()
log = logging.getLogger("generator")

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = os.getenv("RABBITMQ_EXCHANGE", "shop.events")
INTERVAL = float(os.getenv("GENERATOR_INTERVAL", "0.5"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))

# ---------------------------------------------------------------- метрики
DB_OPS = Counter("app_db_operations_total", "Кількість операцій з БД", ["operation", "status"])
DB_OP_LATENCY = Histogram(
    "app_db_operation_duration_seconds", "Тривалість операцій з БД", ["operation"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
DB_ROWS = Counter("app_db_rows_affected_total", "Змінені рядки", ["table", "action"])
TABLE_ROWS = Gauge("app_table_rows", "Кількість рядків у таблиці", ["table"])
ORDERS_BY_STATUS = Gauge("app_orders_by_status", "Замовлення за статусом", ["status"])
REVENUE = Counter("app_revenue_uah_total", "Сума створених замовлень, грн")
MQ_PUBLISHED = Counter("app_mq_messages_published_total", "Опубліковані повідомлення", ["routing_key", "status"])

STATUS_FLOW = {"new": "paid", "paid": "shipped", "shipped": "delivered"}
FIRST_NAMES = ["Олена", "Андрій", "Марія", "Тарас", "Ірина", "Богдан", "Софія", "Дмитро", "Оксана", "Максим"]
LAST_NAMES = ["Шевченко", "Коваленко", "Бондаренко", "Ткаченко", "Кравченко", "Мельник", "Бойко", "Поліщук"]
CITIES = ["Київ", "Львів", "Харків", "Одеса", "Дніпро", "Вінниця", "Полтава", "Чернігів"]


# ---------------------------------------------------------------- підключення
def connect_db() -> psycopg.Connection:
    while True:
        try:
            conn = psycopg.connect(DATABASE_URL, autocommit=True)
            log.info("Підключено до PostgreSQL")
            return conn
        except psycopg.OperationalError as exc:
            log.warning("PostgreSQL недоступний, повтор через 3 с", extra=log_fields(error=str(exc)))
            time.sleep(3)


class Publisher:
    def __init__(self) -> None:
        self.connection = None
        self.channel = None

    def connect(self) -> None:
        while True:
            try:
                params = pika.URLParameters(RABBITMQ_URL)
                params.heartbeat = 30
                self.connection = pika.BlockingConnection(params)
                self.channel = self.connection.channel()
                self.channel.exchange_declare(EXCHANGE, exchange_type="topic", durable=True)
                log.info("Підключено до RabbitMQ")
                return
            except pika.exceptions.AMQPError as exc:
                log.warning("RabbitMQ недоступний, повтор через 3 с", extra=log_fields(error=str(exc)))
                time.sleep(3)

    def publish(self, routing_key: str, body: dict) -> None:
        headers: dict = {}
        with tracer.start_as_current_span(f"publish {routing_key}", kind=SpanKind.PRODUCER) as span:
            span.set_attribute("messaging.system", "rabbitmq")
            span.set_attribute("messaging.destination.name", EXCHANGE)
            span.set_attribute("messaging.rabbitmq.routing_key", routing_key)
            propagate.inject(headers)  # передаємо traceparent у споживача
            body = {**body, "event_type": routing_key,
                    "published_at": datetime.now(timezone.utc).isoformat()}
            for attempt in (1, 2):
                try:
                    if self.channel is None or self.channel.is_closed:
                        self.connect()
                    self.channel.basic_publish(
                        exchange=EXCHANGE, routing_key=routing_key,
                        body=json.dumps(body, ensure_ascii=False, default=str).encode(),
                        properties=pika.BasicProperties(
                            content_type="application/json", delivery_mode=2, headers=headers,
                        ),
                    )
                    MQ_PUBLISHED.labels(routing_key, "ok").inc()
                    return
                except pika.exceptions.AMQPError as exc:
                    log.warning("Помилка публікації, перепідключення",
                                extra=log_fields(error=str(exc), attempt=attempt))
                    self.channel = None
            MQ_PUBLISHED.labels(routing_key, "error").inc()
            span.set_status(Status(StatusCode.ERROR, "publish failed"))

    def tick(self) -> None:
        """Обслуговування heartbeat-ів між публікаціями."""
        try:
            if self.connection and self.connection.is_open:
                self.connection.process_data_events(time_limit=0)
        except pika.exceptions.AMQPError:
            self.channel = None


# ---------------------------------------------------------------- операції
def op_create_customer(conn, pub):
    name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
    email = f"user-{uuid.uuid4().hex[:12]}@example.com"
    row = conn.execute(
        "INSERT INTO customers (full_name, email, city) VALUES (%s, %s, %s) RETURNING id",
        (name, email, random.choice(CITIES)),
    ).fetchone()
    DB_ROWS.labels("customers", "insert").inc()
    log.info("Зареєстровано клієнта", extra=log_fields(customer_id=row[0], email=email))


def op_create_order(conn, pub):
    with conn.transaction():
        customer = conn.execute("SELECT id FROM customers ORDER BY random() LIMIT 1").fetchone()
        products = conn.execute(
            "SELECT id, price, stock FROM products WHERE stock > 0 ORDER BY random() LIMIT %s",
            (random.randint(1, 4),),
        ).fetchall()
        if not customer or not products:
            log.warning("Немає клієнтів або товарів на складі")
            return
        order_id = conn.execute(
            "INSERT INTO orders (customer_id) VALUES (%s) RETURNING id", (customer[0],)
        ).fetchone()[0]
        total = 0.0
        for product_id, price, stock in products:
            qty = random.randint(1, min(3, stock))
            conn.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, price) VALUES (%s, %s, %s, %s)",
                (order_id, product_id, qty, price),
            )
            conn.execute("UPDATE products SET stock = stock - %s WHERE id = %s", (qty, product_id))
            total += float(price) * qty
        conn.execute("UPDATE orders SET total = %s WHERE id = %s", (total, order_id))
    DB_ROWS.labels("orders", "insert").inc()
    DB_ROWS.labels("order_items", "insert").inc(len(products))
    DB_ROWS.labels("products", "update").inc(len(products))
    REVENUE.inc(total)
    trace.get_current_span().set_attribute("order.id", order_id)
    log.info("Створено замовлення", extra=log_fields(order_id=order_id, items=len(products), total=round(total, 2)))
    pub.publish("order.created", {"order_id": order_id, "customer_id": customer[0],
                                  "total": round(total, 2), "items": len(products)})


def op_advance_order(conn, pub):
    row = conn.execute(
        "SELECT id, status FROM orders WHERE status IN ('new', 'paid', 'shipped') "
        "ORDER BY random() LIMIT 1"
    ).fetchone()
    if not row:
        return
    order_id, status = row
    new_status = STATUS_FLOW[status]
    conn.execute("UPDATE orders SET status = %s, updated_at = now() WHERE id = %s", (new_status, order_id))
    DB_ROWS.labels("orders", "update").inc()
    log.info("Змінено статус замовлення",
             extra=log_fields(order_id=order_id, old_status=status, new_status=new_status))
    pub.publish("order.status_changed", {"order_id": order_id, "old_status": status, "new_status": new_status})


def op_cancel_order(conn, pub):
    with conn.transaction():
        row = conn.execute(
            "SELECT id FROM orders WHERE status = 'new' ORDER BY random() LIMIT 1 FOR UPDATE SKIP LOCKED"
        ).fetchone()
        if not row:
            return
        order_id = row[0]
        conn.execute(
            "UPDATE products p SET stock = p.stock + oi.quantity "
            "FROM order_items oi WHERE oi.order_id = %s AND oi.product_id = p.id",
            (order_id,),
        )
        conn.execute("UPDATE orders SET status = 'cancelled', updated_at = now() WHERE id = %s", (order_id,))
    DB_ROWS.labels("orders", "update").inc()
    log.warning("Замовлення скасовано клієнтом", extra=log_fields(order_id=order_id))
    pub.publish("order.cancelled", {"order_id": order_id})


def op_restock(conn, pub):
    cur = conn.execute(
        "UPDATE products SET stock = stock + %s WHERE stock < 30 RETURNING id", (random.randint(20, 80),)
    )
    count = len(cur.fetchall())
    if count:
        DB_ROWS.labels("products", "update").inc(count)
        log.info("Поповнено склад", extra=log_fields(products=count))


def op_analytics(conn, pub):
    # «Важкий» звіт; зрідка додаємо штучну затримку, щоб побачити повільні запити.
    if random.random() < 0.1:
        conn.execute("SELECT pg_sleep(%s)", (random.uniform(0.3, 1.2),))
    rows = conn.execute(
        """
        SELECT p.category, count(DISTINCT o.id) AS orders, sum(oi.quantity * oi.price) AS revenue
        FROM orders o
        JOIN order_items oi ON oi.order_id = o.id
        JOIN products p ON p.id = oi.product_id
        WHERE o.created_at > now() - interval '1 hour' AND o.status <> 'cancelled'
        GROUP BY p.category ORDER BY revenue DESC
        """
    ).fetchall()
    log.info("Сформовано аналітичний звіт", extra=log_fields(categories=len(rows)))


def op_invalid(conn, pub):
    """Навмисно некоректна операція — для демонстрації помилок у метриках/логах/трейсах."""
    if random.random() < 0.5:
        conn.execute(
            "INSERT INTO customers (full_name, email, city) "
            "SELECT full_name, email, city FROM customers ORDER BY random() LIMIT 1"
        )  # порушення UNIQUE(email)
    else:
        conn.execute(
            "INSERT INTO order_items (order_id, product_id, quantity, price) "
            "SELECT id, 1, -1, 10 FROM orders ORDER BY random() LIMIT 1"
        )  # порушення CHECK (quantity > 0)


def op_cleanup(conn, pub):
    cur = conn.execute(
        "DELETE FROM orders WHERE status = 'cancelled' AND updated_at < now() - interval '10 minutes'"
    )
    if cur.rowcount:
        DB_ROWS.labels("orders", "delete").inc(cur.rowcount)
        log.info("Видалено старі скасовані замовлення", extra=log_fields(deleted=cur.rowcount))


OPERATIONS = [
    (op_create_order, 40),
    (op_advance_order, 30),
    (op_create_customer, 10),
    (op_analytics, 8),
    (op_cancel_order, 5),
    (op_restock, 4),
    (op_invalid, 2),
    (op_cleanup, 1),
]


def run_operation(conn, pub, func) -> None:
    name = func.__name__.removeprefix("op_")
    start = time.perf_counter()
    with tracer.start_as_current_span(f"operation {name}") as span:
        span.set_attribute("app.operation", name)
        try:
            func(conn, pub)
            DB_OPS.labels(name, "ok").inc()
        except psycopg.errors.IntegrityError as exc:
            DB_OPS.labels(name, "error").inc()
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            log.error("Порушення обмеження цілісності БД",
                      extra=log_fields(operation=name, error=str(exc).splitlines()[0],
                                       sqlstate=exc.sqlstate))
        except psycopg.Error as exc:
            DB_OPS.labels(name, "error").inc()
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            log.exception("Помилка під час роботи з БД", extra=log_fields(operation=name))
            raise
        finally:
            DB_OP_LATENCY.labels(name).observe(time.perf_counter() - start)


def refresh_gauges(conn) -> None:
    for table in ("customers", "products", "orders", "order_items", "event_log"):
        count = conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]  # noqa: S608 - фіксований список
        TABLE_ROWS.labels(table).set(count)
    stats = dict(conn.execute("SELECT status, count(*) FROM orders GROUP BY status").fetchall())
    for status in ("new", "paid", "shipped", "delivered", "cancelled"):
        ORDERS_BY_STATUS.labels(status).set(stats.get(status, 0))


def main() -> None:
    start_http_server(METRICS_PORT)
    log.info("Генератор запущено", extra=log_fields(interval=INTERVAL, metrics_port=METRICS_PORT))

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    conn = connect_db()
    pub = Publisher()
    pub.connect()
    funcs, weights = zip(*OPERATIONS)
    last_gauges = 0.0

    while running:
        try:
            run_operation(conn, pub, random.choices(funcs, weights)[0])
            if time.monotonic() - last_gauges > 10:
                refresh_gauges(conn)
                last_gauges = time.monotonic()
        except psycopg.OperationalError:
            log.error("Втрачено з'єднання з PostgreSQL, перепідключення")
            conn = connect_db()
        except psycopg.Error:
            pass  # вже залоговано в run_operation
        pub.tick()
        time.sleep(random.uniform(INTERVAL * 0.5, INTERVAL * 1.5))

    log.info("Генератор зупинено")
    trace.get_tracer_provider().shutdown()


if __name__ == "__main__":
    main()
