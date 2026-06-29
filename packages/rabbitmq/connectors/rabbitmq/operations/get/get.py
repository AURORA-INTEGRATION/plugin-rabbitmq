"""rabbitmq connector — get."""
from __future__ import annotations

from aurora_engine.connector_helper import get_connector_config

from connectors.rabbitmq import client


def run(input: dict, context: dict) -> dict:
    config = get_connector_config("rabbitmq", input["rabbitmq_alias"])
    return client.get(config, input["queue"], auto_ack=input.get("auto_ack", True))
