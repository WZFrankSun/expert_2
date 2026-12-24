"""Explicit Kafka configuration, independent of workflow activation."""
import ssl
from collections.abc import Mapping
from dataclasses import dataclass, field

from .contract import Record, Source, event_id


@dataclass(frozen=True)
class KafkaSettings:
    source: Source
    group: str
    dlq: str
    client: dict = field(repr=False)


def load_kafka(env: Mapping[str, str]) -> KafkaSettings | None:
    def required(name):
        value = env.get("KAFKA_" + name, "")
        if not value.strip():
            raise ValueError("Missing Kafka configuration: " + name)
        return value

    enabled = env.get("KAFKA_ENABLED", "false").strip().lower()
    if enabled == "false":
        return None
    if enabled != "true":
        raise ValueError("Invalid KAFKA_ENABLED")
    source = Source(required("SOURCE_ID"), required("TOPIC_INSTANCE_ID"), required("TOPIC"))
    if len(event_id(Record(source, 99999, 2**63 - 1, None, None))) > 128:
        raise ValueError("Kafka source, topic instance and topic names are too long for event IDs")
    dlq = required("DLQ_TOPIC")
    if dlq.strip() != dlq or dlq == source.topic:
        raise ValueError("Invalid DLQ topic")
    servers = required("BOOTSTRAP_SERVERS")
    protocol = required("SECURITY_PROTOCOL")
    client = dict(bootstrap_servers=servers, security_protocol=protocol)
    if protocol == "PLAINTEXT":
        if env.get("KAFKA_LOCAL_TEST") != "true" or any(
            server.strip().split(":")[0] not in ("localhost", "127.0.0.1")
            for server in servers.split(",")
        ):
            raise ValueError("Plaintext requires local test brokers")
    elif protocol in ("SSL", "SASL_SSL"):
        client["ssl_context"] = ssl.create_default_context(cafile=env.get("KAFKA_CA_FILE"))
        if protocol == "SASL_SSL":
            mechanism = required("SASL_MECHANISM")
            if mechanism not in ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"):
                raise ValueError("Unsupported SASL mechanism")
            client.update(sasl_mechanism=mechanism, sasl_plain_username=required("SASL_USERNAME"),
                          sasl_plain_password=required("SASL_PASSWORD"))
    else:
        raise ValueError("Unsupported Kafka security protocol")
    return KafkaSettings(source, required("GROUP_ID"), dlq, client)
