"""Споживач подій з RabbitMQ.

Отримує події про замовлення (order.*), продовжує трейс, розпочатий
генератором (контекст передається в заголовках повідомлення), і записує
подію в таблицю event_log. Збирає метрики обробки та затримки доставки.
"""
import json
import logging
import os
import random
import time
from datetime import datetime, timezone

import pika
import psycopg
from opentelemetry import propagate, trace
from opentelemetry.instrumentation.psycopg import PsycopgInstrumentor
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import Counter, Histogram, start_http_server

from obs import log_fields, setup_logging, setup_tracing

tracer = setup_tracing()
setup_logging()
PsycopgInstrumentor().instrument()
log = logging.getLogger("consumer")

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = os.getenv("RABBITMQ_EXCHANGE", "shop.events")
QUEUE = os.getenv("RABBITMQ_QUEUE", "order_events")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8002"))
FAILURE_RATE = float(os.getenv("CONSUMER_FAILURE_RATE", "0.01"))

CONSUMED = Counter("app_mq_messages_consumed_total", "Оброблені повідомлення", ["event_type", "status"])
PROCESSING = Histogram(
    "app_mq_processing_duration_seconds", "Тривалість обробки повідомлення", ["event_type"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)
DELIVERY_LAG = Histogram(
    "app_mq_end_to_end_latency_seconds", "Час від публікації до обробки",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)


def connect_db() -> psycopg.Connection:
    while True:
        try:
            conn = psycopg.connect(DATABASE_URL, autocommit=True)
            log.info("Підключено до PostgreSQL")
            return conn
        except psycopg.OperationalError as exc:
            log.warning("PostgreSQL недоступний, повтор через 3 с", extra=log_fields(error=str(exc)))
            time.sleep(3)


class Consumer:
    def __init__(self) -> None:
        self.db = connect_db()

    def handle(self, channel, method, properties, body: bytes) -> None:
        ctx = propagate.extract(properties.headers or {})
        start = time.perf_counter()
        event_type = method.routing_key
        with tracer.start_as_current_span(f"consume {event_type}", context=ctx, kind=SpanKind.CONSUMER) as span:
            span.set_attribute("messaging.system", "rabbitmq")
            span.set_attribute("messaging.source.name", QUEUE)
            span.set_attribute("messaging.rabbitmq.routing_key", event_type)
            try:
                event = json.loads(body)
                span.set_attribute("order.id", event.get("order_id", -1))
                published_at = datetime.fromisoformat(event["published_at"])
                DELIVERY_LAG.observe((datetime.now(timezone.utc) - published_at).total_seconds())

                if random.random() < FAILURE_RATE:
                    raise RuntimeError("Імітований збій обробки повідомлення")

                self.db.execute(
                    "INSERT INTO event_log (event_type, order_id, payload, published_at) "
                    "VALUES (%s, %s, %s, %s)",
                    (event_type, event.get("order_id"), json.dumps(event, ensure_ascii=False), published_at),
                )
                channel.basic_ack(method.delivery_tag)
                CONSUMED.labels(event_type, "ok").inc()
                log.info("Подію оброблено", extra=log_fields(event_type=event_type, order_id=event.get("order_id")))
            except psycopg.OperationalError:
                channel.basic_nack(method.delivery_tag, requeue=True)
                CONSUMED.labels(event_type, "requeued").inc()
                log.error("Втрачено з'єднання з БД, повідомлення повернуто в чергу")
                self.db = connect_db()
            except Exception as exc:  # noqa: BLE001
                channel.basic_nack(method.delivery_tag, requeue=False)
                CONSUMED.labels(event_type, "error").inc()
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                log.error("Помилка обробки події", extra=log_fields(event_type=event_type, error=str(exc)))
            finally:
                PROCESSING.labels(event_type).observe(time.perf_counter() - start)

    def run(self) -> None:
        while True:
            try:
                params = pika.URLParameters(RABBITMQ_URL)
                params.heartbeat = 30
                connection = pika.BlockingConnection(params)
                channel = connection.channel()
                channel.exchange_declare(EXCHANGE, exchange_type="topic", durable=True)
                channel.queue_declare(QUEUE, durable=True)
                channel.queue_bind(QUEUE, EXCHANGE, routing_key="order.*")
                channel.basic_qos(prefetch_count=20)
                channel.basic_consume(QUEUE, self.handle)
                log.info("Очікування подій", extra=log_fields(queue=QUEUE, exchange=EXCHANGE))
                channel.start_consuming()
            except pika.exceptions.AMQPError as exc:
                log.warning("RabbitMQ недоступний, повтор через 3 с", extra=log_fields(error=str(exc)))
                time.sleep(3)


if __name__ == "__main__":
    start_http_server(METRICS_PORT)
    Consumer().run()
