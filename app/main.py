"""Flask drill UI for a quota-limited Prometheus scrape migration."""
from __future__ import annotations

import os

from flask import Flask, Response, jsonify, render_template, request

from .engine import (
    ConfigError,
    MigrationDrill,
    SampleControlError,
)
from .target import register_targets


def create_app() -> Flask:
    app = Flask(__name__)
    base = f"http://{os.environ.get('TARGET_HOST', 'target')}:{os.environ.get('TARGET_PORT', '8001')}"
    old_url = os.environ.get("OLD_METRICS_URL", f"{base}/old/metrics")
    new_url = os.environ.get("NEW_METRICS_URL", f"{base}/new/metrics")

    drill = MigrationDrill(old_url, new_url)
    app.extensions["drill"] = drill
    register_targets(app)

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/metrics")
    def metrics():
        # Prometheus text exposition (0.0.4).  The body is rendered from the
        # drill's booked-readings ledger plus the current unsettled-round flag.
        return Response(
            drill.metrics_text(),
            mimetype="text/plain",
            content_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.get("/api/metrics")
    def api_metrics():
        return jsonify(drill.metrics_snapshot())

    @app.get("/api/state")
    def state():
        return jsonify(drill.state())

    @app.get("/api/sample/state")
    def sample_state():
        try:
            return jsonify(drill.sample_states())
        except SampleControlError as exc:
            return jsonify({"error": str(exc)}), 502

    @app.post("/api/sample/control")
    def sample_control():
        data = request.get_json(silent=True) or {}
        shard = str(data.get("shard", ""))
        action = str(data.get("action", ""))
        target = str(data.get("target", "migrated"))
        try:
            result = drill.sample_control(
                shard,
                action,
                target=target,
                amount=_int_optional(data.get("amount")),
                ms=_float_optional(data.get("ms")),
            )
        except ConfigError as exc:
            return jsonify({"error": str(exc)}), 400
        except SampleControlError as exc:
            return jsonify({"error": str(exc)}), 400 if "必须" in str(exc) else 502
        return jsonify(result)

    @app.post("/api/config")
    def configure():
        data = request.get_json(silent=True) or {}
        try:
            return jsonify(drill.configure(
                old_last_round=_int(data.get("old_last_round"), 0),
                cap=_int(data.get("cap"), 2),
                timeout_s=_float(data.get("timeout_s"), 3.0),
                old_mode=str(data.get("old_mode", "fast")),
                old_slow_ms=_float(data.get("old_slow_ms"), 0.0),
                new_mode=str(data.get("new_mode", "fast")),
                new_slow_ms=_float(data.get("new_slow_ms"), 0.0),
            ))
        except ConfigError as exc:
            return jsonify({"error": str(exc)}), 400

    @app.post("/api/round")
    def next_round():
        return jsonify(drill.open_round())

    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    return app


def _int(value, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _float(value, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _int_optional(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float_optional(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


app = create_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
