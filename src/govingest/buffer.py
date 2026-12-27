"""SP1 Durable Buffer on Apache Kafka.

append() returns only after the broker confirms the write to all in-sync replicas (acks=all, idempotent
producer). Thus an acknowledgement after append() is an acknowledgement after a durable write (D10).
The position of a reader is a map of partition to next offset, kept in the position store (SP2), so the
position moves only after publication (DP4)."""
from __future__ import annotations

import json
import threading
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


class BufferUnavailable(Exception):
    pass


_TRANSIENT_KAFKA = {
    KafkaError.NOT_LEADER_FOR_PARTITION,
    KafkaError.LEADER_NOT_AVAILABLE,
    KafkaError.REQUEST_TIMED_OUT,
}


def _watermark_offsets(consumer: Consumer, topic: str, partition: int) -> tuple[int, int]:
    """Read partition watermarks. Retry a short time when the broker is not yet leader."""
    last: KafkaException | None = None
    for attempt in range(5):
        try:
            return consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
        except KafkaException as exc:
            last = exc
            err = exc.args[0] if exc.args else None
            code = err.code() if err is not None and hasattr(err, "code") else None
            if code not in _TRANSIENT_KAFKA or attempt == 4:
                raise BufferUnavailable(str(exc)) from exc
            time.sleep(0.2 * (attempt + 1))
    raise BufferUnavailable(str(last))


def offset_count(start: dict[str, int], end: dict[str, int]) -> int:
    """The number of offsets in the read range. The broker gives the offsets, so this total does not use the records
    that the reader gave. Topics have no compaction and no transactions, thus each offset is one record."""
    return sum(end[p] - start[p] for p in end)


class Topic:
    def __init__(self, kafka_conf: dict, name: str):
        if "bootstrap.servers" not in kafka_conf:
            raise BufferUnavailable("GOVINGEST_KAFKA_BOOTSTRAP is not set")
        self.conf, self.name = dict(kafka_conf), name
        self.start_offsets: dict[str, int] = {}                 # set by read(): the first offset of each partition
        self._producer: Producer | None = None
        self._lock = threading.Lock()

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

    def _get_producer(self) -> Producer:
        with self._lock:
            if self._producer is None:
                self._producer = Producer({**self.conf, "enable.idempotence": True, "acks": "all"})
            return self._producer

    def append(self, record: dict, key: str | None = None, timeout: float = 15.0) -> tuple[int, int]:
        producer = self._get_producer()
        result: dict = {}
        done_event = threading.Event()

        def done(err, msg):
            result["err"], result["msg"] = err, msg
            done_event.set()

        producer.produce(self.name, json.dumps(record, separators=(",", ":")).encode(),
                         key=key.encode() if key is not None else None, on_delivery=done)
        deadline = time.monotonic() + timeout
        while not done_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            producer.poll(min(0.05, remaining))
        if not done_event.is_set() or result.get("err") is not None or "msg" not in result:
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
            ends, assign, starts = {}, [], {}
            for p in sorted(meta.partitions):
                low, high = _watermark_offsets(c, self.name, p)
                stored = position.get(str(p))
                if stored is not None and low > stored:
                    raise BufferUnavailable(
                        f"retention gap on partition {p}: stored offset {stored} is below low watermark {low}")
                if stored is not None and stored > high:
                    raise BufferUnavailable(
                        f"stored offset {stored} on partition {p} is after the end {high}: the topic was made again")
                start = max(position.get(str(p), low), low)
                ends[p] = high
                starts[str(p)] = start
                if start < high:
                    assign.append(TopicPartition(self.name, p, start))
            self.start_offsets, new_pos = starts, dict(starts)
            out: list[dict] = []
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
                    if p is None or o is None:
                        raise BufferUnavailable("message is missing partition or offset")
                    if o >= ends[p]:
                        remaining.discard(p)
                        continue
                    value = None
                    raw = msg.value()
                    if raw:
                        try:
                            value = json.loads(raw)
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            value = {"__raw_decode_error__": True,
                                     "raw": raw.decode("utf-8", errors="replace")}
                    key_bytes = msg.key()
                    out.append({"partition": p, "offset": o, "key": key_bytes.decode() if key_bytes else None,
                                "value": value})
                    new_pos[str(p)] = o + 1
                    if o + 1 >= ends[p]:
                        remaining.discard(p)
            return out, new_pos
        finally:
            c.close()
