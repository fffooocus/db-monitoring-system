"""Спільний модуль спостережуваності для всіх Python-сервісів.

- Структуровані JSON-логи у stdout + відправка у Grafana Loki (HTTP push API).
- Трасування через OpenTelemetry з експортом у Grafana Tempo (OTLP/HTTP).
- У кожен запис логу додається trace_id/span_id, що дозволяє в Grafana
  переходити з логу в трейс і навпаки.
"""
import json
import logging
import os
import queue
import sys
import threading
import time
from datetime import datetime, timezone

import requests
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

SERVICE_NAME = os.getenv("SERVICE_NAME", "app")
LOKI_URL = os.getenv("LOKI_URL", "http://loki:3100")
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://tempo:4318")


def setup_tracing() -> trace.Tracer:
    resource = Resource.create({
        "service.name": SERVICE_NAME,
        "service.namespace": "db-monitoring",
        "deployment.environment": os.getenv("ENVIRONMENT", "docker"),
    })
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=f"{OTLP_ENDPOINT}/v1/traces")
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return trace.get_tracer(SERVICE_NAME)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        data = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "service": SERVICE_NAME,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid:
            data["trace_id"] = format(ctx.trace_id, "032x")
            data["span_id"] = format(ctx.span_id, "016x")
        extra = getattr(record, "fields", None)
        if isinstance(extra, dict):
            data.update(extra)
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False, default=str)


class LokiHandler(logging.Handler):
    """Буферизований обробник: форматує запис одразу (щоб захопити поточний
    trace_id), а відправляє пакетами у фоновому потоці раз на секунду."""

    def __init__(self, url: str, labels: dict, flush_interval: float = 1.0):
        super().__init__()
        self.push_url = f"{url}/loki/api/v1/push"
        self.labels = labels
        self.flush_interval = flush_interval
        self.queue: "queue.Queue[tuple[str, str, str]]" = queue.Queue(maxsize=10000)
        self.session = requests.Session()
        threading.Thread(target=self._worker, daemon=True, name="loki-push").start()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            line = self.format(record)
            self.queue.put_nowait((str(time.time_ns()), record.levelname, line))
        except queue.Full:
            pass
        except Exception:  # noqa: BLE001 - логування не повинно ламати застосунок
            self.handleError(record)

    def _worker(self) -> None:
        while True:
            time.sleep(self.flush_interval)
            batch = []
            while not self.queue.empty() and len(batch) < 1000:
                batch.append(self.queue.get_nowait())
            if not batch:
                continue
            streams: dict[str, list] = {}
            for ts, level, line in batch:
                streams.setdefault(level, []).append([ts, line])
            payload = {"streams": [
                {"stream": {**self.labels, "level": level}, "values": values}
                for level, values in streams.items()
            ]}
            try:
                self.session.post(self.push_url, json=payload, timeout=5)
            except requests.RequestException:
                # Loki недоступний — логи все одно є у stdout контейнера.
                pass


def setup_logging(level: str | None = None) -> None:
    level = level or os.getenv("LOG_LEVEL", "INFO")
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()

    formatter = JsonFormatter()
    stdout = logging.StreamHandler(sys.stdout)
    stdout.setFormatter(formatter)
    root.addHandler(stdout)

    loki = LokiHandler(LOKI_URL, {"job": "python-app", "service": SERVICE_NAME})
    loki.setFormatter(formatter)
    root.addHandler(loki)

    for noisy in ("urllib3", "pika", "uvicorn.access", "httpx"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def log_fields(**fields) -> dict:
    """Зручний хелпер: log.info("msg", extra=log_fields(order_id=1))."""
    return {"fields": fields}
