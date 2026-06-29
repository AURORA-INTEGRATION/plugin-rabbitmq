"""Shared client for the `rabbitmq` connector (pika BlockingConnection)."""
from __future__ import annotations

import json
from typing import Any

import pika


def _connect(config: dict[str, Any]) -> pika.BlockingConnection:
    if config.get("url"):
        return pika.BlockingConnection(pika.URLParameters(config["url"]))
    creds = pika.PlainCredentials(config.get("username") or "guest", config.get("password") or "guest")
    params = pika.ConnectionParameters(
        host=config.get("host") or "localhost", port=int(config.get("port") or 5672),
        virtual_host=config.get("vhost") or "/", credentials=creds)
    return pika.BlockingConnection(params)


def publish(config, exchange, routing_key, body):
    payload = body if isinstance(body, (bytes, bytearray)) else         (body.encode("utf-8") if isinstance(body, str) else json.dumps(body).encode("utf-8"))
    conn = _connect(config)
    try:
        ch = conn.channel()
        ch.basic_publish(exchange=exchange or "", routing_key=routing_key, body=payload)
        return {"exchange": exchange or "", "routing_key": routing_key, "ok": True}
    finally:
        conn.close()


def get(config, queue, auto_ack=True):
    conn = _connect(config)
    try:
        ch = conn.channel()
        method, props, body = ch.basic_get(queue=queue, auto_ack=auto_ack)
        if method is None:
            return {"message": None, "empty": True}
        try:
            value = json.loads(body.decode("utf-8"))
        except Exception:  # noqa: BLE001
            value = body.decode("utf-8", errors="replace")
        return {"message": value, "delivery_tag": method.delivery_tag, "empty": False}
    finally:
        conn.close()


def test_connection(config: dict[str, Any]) -> dict[str, Any]:
    try:
        _connect(config).close()
        return {"ok": True}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc)}
