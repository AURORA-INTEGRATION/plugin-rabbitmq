"""rabbitmq connector — publish."""
from __future__ import annotations

from aurora_engine.connector_helper import get_connector_config

from connectors.rabbitmq import client


def run(input: dict, context: dict) -> dict:
    config = get_connector_config("rabbitmq", input["rabbitmq_alias"])
    return client.publish(config, input.get("exchange", ""), input["routing_key"], input["body"])
