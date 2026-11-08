"""SP1 Durable Buffer on Apache Kafka.

append() returns only after the broker confirms the write to all in-sync replicas (acks=all, idempotent
producer). Thus an acknowledgement after append() is an acknowledgement after a durable write (D10).
The position of a reader is a map of partition to next offset, kept in the position store (SP2), so the
position moves only after publication (DP4)."""
from __future__ import annotations

import json

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


class BufferUnavailable(Exception):
    pass


class Topic:
    def __init__(self, kafka_conf: dict, name: str):
        if "bootstrap.servers" not in kafka_conf:
            raise BufferUnavailable("GOVINGEST_KAFKA_BOOTSTRAP is not set")
        self.conf, self.name = dict(kafka_conf), name
        self._producer = None

    def ensure(self, partitions: int = 3, replication: int = 1) -> None:
        """Create the topic if it does not exist. In Kubernetes a Strimzi KafkaTopic resource does this."""
        admin = AdminClient(self.conf)
        if self.name in admin.list_topics(timeout=10).topics:
            return
        fut = admin.create_topics([NewTopic(self.name, partitions, replication)])[self.name]
        try:
            fut.result(15)
        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise

    def append(self, record: dict, key: str | None = None, timeout: float = 15.0) -> tuple[int, int]:
        if self._producer is None:
            self._producer = Producer({**self.conf, "enable.idempotence": True, "acks": "all"})
        result: dict = {}

        def done(err, msg):
            result["err"], result["msg"] = err, msg
        self._producer.produce(self.name, json.dumps(record, separators=(",", ":")).encode(),
                               key=key.encode() if key is not None else None, on_delivery=done)
        self._producer.flush(timeout)
        if result.get("err") is not None or "msg" not in result:
            raise BufferUnavailable(str(result.get("err") or "delivery timeout"))
        return result["msg"].partition(), result["msg"].offset()

    def read(self, position: dict | None, max_records: int = 100_000, timeout: float = 30.0) -> tuple[list[dict], dict]:
        """Read from the position up to the end offsets at the start of the read. Return records and the
        new position. Each record has partition, offset, key and value."""
        c = Consumer({**self.conf, "group.id": f"govingest-{self.name}", "enable.auto.commit": False,
                      "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
        try:
            meta = c.list_topics(self.name, timeout=10).topics[self.name]
            if meta.error is not None:
                raise BufferUnavailable(str(meta.error))
            position = {str(k): int(v) for k, v in (position or {}).items()}
            ends, assign = {}, []
            for p in sorted(meta.partitions):
                low, high = c.get_watermark_offsets(TopicPartition(self.name, p), timeout=10)
                start = max(position.get(str(p), low), low)
                ends[p] = high
                if start < high:
                    assign.append(TopicPartition(self.name, p, start))
            new_pos = {str(p): max(position.get(str(p), 0), 0) for p in ends}
            out = []
            if assign:
                c.assign(assign)
                remaining = {tp.partition for tp in assign}
                while remaining and len(out) < max_records:
                    msg = c.poll(timeout)
                    if msg is None:
                        raise BufferUnavailable(f"no message before timeout, partitions {sorted(remaining)}")
                    if msg.error():
                        raise BufferUnavailable(str(msg.error()))
                    p, o = msg.partition(), msg.offset()
                    if o >= ends[p]:
                        remaining.discard(p)
                        continue
                    out.append({"partition": p, "offset": o, "key": msg.key().decode() if msg.key() else None,
                                "value": json.loads(msg.value()) if msg.value() else None})
                    new_pos[str(p)] = o + 1
                    if o + 1 >= ends[p]:
                        remaining.discard(p)
            return out, new_pos
        finally:
            c.close()
