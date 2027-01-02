import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypedDict

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from simulator.machine import Machine

logger = logging.getLogger(__name__)

HEARTBEAT = "oee.machine.heartbeat"
STATE = "oee.machine.state"
PRODUCTION = "oee.production"
SCHEMAS = {
    HEARTBEAT: "heartbeat.avsc",
    STATE: "state.avsc",
    PRODUCTION: "production.avsc",
}


class HeartbeatEvent(TypedDict):
    line_id: str
    machine_id: str
    event_time: datetime
    state: str
    reason_code: str | None


class EventPublisher:
    def __init__(self, bootstrap_servers: str, registry_url: str) -> None:
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})
        registry = SchemaRegistryClient({"url": registry_url})
        self.serializers = {
            topic: AvroSerializer(
                registry,  # pyright: ignore[reportCallIssue]
                (Path("schemas") / filename).read_text(encoding="utf-8"),
                conf={"auto.register.schemas": False},
            )
            for topic, filename in SCHEMAS.items()
        }

    def send(self, topic: str, event: Mapping[str, object]) -> None:
        machine_id = event["machine_id"]
        if not isinstance(machine_id, str):
            raise TypeError("machine_id must be a string")
        context = SerializationContext(topic, MessageField.VALUE)
        self.producer.produce(
            topic,
            key=machine_id.encode("utf-8"),
            value=self.serializers[topic](event, context),
            on_delivery=report_delivery,
        )


def report_delivery(error: KafkaError | None, message: Message) -> None:
    if error is not None:
        logger.error("Kafka delivery failed for %s: %s", message.topic(), error)


def heartbeat(line_id: str, machine: Machine, state: str, forced_reason: str | None = None) -> dict[str, Any]:
    return {
        "line_id": line_id,
        "machine_id": machine.machine_id,
        "event_time": datetime.now(UTC),
        "state": state,
        "reason_code": (forced_reason or machine.reason_code) if state == "STOP" else None,
    }
