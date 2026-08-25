"""Small Prometheus-compatible metrics endpoint with no extra runtime dependency."""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Metrics:
    def __init__(self) -> None:
        self._values: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._lock = threading.Lock()

    def inc(self, name: str, amount: float = 1, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._values[key] = self._values.get(key, 0) + amount

    def set(self, name: str, value: float, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._values[key] = value

    def render(self) -> str:
        with self._lock:
            values = list(self._values.items())

        types = {
            "market_messages_published_total": "counter",
            "market_messages_stored_total": "counter",
            "market_batches_stored_total": "counter",
            "market_last_event_timestamp_seconds": "gauge",
        }
        lines = [
            "# HELP ingestion_up Whether the ingestion process is running.",
            "# TYPE ingestion_up gauge",
            "ingestion_up 1",
        ]
        for name, metric_type in types.items():
            lines.append(f"# TYPE {name} {metric_type}")
            for (metric_name, labels), value in values:
                if metric_name != name:
                    continue
                label_text = ""
                if labels:
                    label_text = "{" + ",".join(
                        f'{key}="{value.replace(chr(34), chr(92) + chr(34))}"'
                        for key, value in labels
                    ) + "}"
                lines.append(f"{name}{label_text} {value}")
        return "\n".join(lines) + "\n"


class MetricsServer:
    def __init__(self, metrics: Metrics, host: str = "0.0.0.0", port: int = 8000):
        self.metrics = metrics
        self.server = ThreadingHTTPServer((host, port), self._handler())
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def _handler(self):
        metrics = self.metrics

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802 - required by BaseHTTPRequestHandler
                if self.path == "/health":
                    body = b"ok\n"
                    content_type = "text/plain; charset=utf-8"
                elif self.path == "/metrics":
                    body = metrics.render().encode()
                    content_type = "text/plain; version=0.0.4; charset=utf-8"
                else:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                return

        return Handler

    def start(self) -> None:
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
