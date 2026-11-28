"""Resolve Kafka ranges without silently accepting expired data."""

import random
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition


OFFSET_ATTEMPTS = 10
TRANSIENT_ERRORS = {
    KafkaError._TRANSPORT,
    KafkaError._DESTROY_BROKER,
    KafkaError._ALL_BROKERS_DOWN,
    KafkaError._TIMED_OUT,
    KafkaError.REQUEST_TIMED_OUT,
    KafkaError.LEADER_NOT_AVAILABLE,
    KafkaError.NOT_LEADER_FOR_PARTITION,
}


def offset_for_time(consumer, topic, timestamp, partition=0):
    partitions = consumer.offsets_for_times(
        [TopicPartition(topic, partition, timestamp)], timeout=30.0,
    )
    if not partitions:
        return -1
    result = partitions[0]
    if result.error is not None:
        raise KafkaException(result.error)
    return result.offset


def compute_shard_range(consumer, topic, start_ms, end_ms, shard_idx, shard_count, partition=0):
    """Resolve the range for the older, standalone consumer CLI."""
    start = offset_for_time(consumer, topic, start_ms, partition)
    if start < 0:
        raise RuntimeError(f"could not resolve start offset for ts={start_ms}")
    end = offset_for_time(consumer, topic, end_ms, partition)
    if end < 0:
        _, end = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10.0)
    if end <= start:
        raise RuntimeError(
            f"{topic} shard {shard_idx}/{shard_count}: window [{start_ms}..{end_ms}] "
            f"resolved to an empty or reversed offset range [{start}..{end}]"
        )
    chunk = (end - start) // shard_count
    shard_start = start + shard_idx * chunk
    shard_end = end if shard_idx == shard_count - 1 else shard_start + chunk
    if shard_end <= shard_start:
        raise RuntimeError(f"{topic} shard {shard_idx}/{shard_count}: empty shard range")
    return start, end, shard_start, shard_end


def open_with_retry(conf, resolve, label):
    """Run a metadata operation using a fresh consumer after a transient failure."""
    for attempt in range(1, OFFSET_ATTEMPTS + 1):
        consumer = Consumer(conf)
        try:
            return consumer, resolve(consumer)
        except BaseException as exc:
            consumer.close()
            if not isinstance(exc, KafkaException) or attempt == OFFSET_ATTEMPTS:
                raise
            error = exc.args[0]
            if error.fatal() or (error.code() not in TRANSIENT_ERRORS and not error.retriable()):
                raise
            delay = min(2 ** (attempt - 1), 8) + random.random()
            print(f"[{label}] offset lookup attempt {attempt}/{OFFSET_ATTEMPTS} "
                  f"failed ({error.name()}), retrying in {delay:.1f}s", file=sys.stderr, flush=True)
            time.sleep(delay)


def open_shard(conf, topic, start_ms, end_ms, shard_idx, shard_count, partition=0):
    return open_with_retry(
        conf,
        lambda c: compute_shard_range(c, topic, start_ms, end_ms, shard_idx, shard_count, partition),
        f"{topic} partition {partition} shard {shard_idx}/{shard_count}",
    )


def open_planned_shard(conf, topic, partition, start, end):
    """Check that the exact half-open range in the plan is still readable."""
    def resolve(consumer):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=20)
        if not low <= start <= end <= high:
            raise RuntimeError(
                f"{topic}[{partition}] planned offsets [{start}, {end}) "
                f"are outside the broker range [{low}, {high})"
            )
        return start, end, start, end

    return open_with_retry(conf, resolve, f"{topic} partition {partition}")


def retained_timestamp(consumer, topic, partition, low):
    consumer.assign([TopicPartition(topic, partition, low)])
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            message = consumer.poll(2)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            if message.offset() != low or message.timestamp()[1] < 0:
                raise RuntimeError(f"cannot check retention at {topic}[{partition}] offset {low}")
            return message.timestamp()[1]
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT))
    finally:
        consumer.unassign()


def partition_window(consumer, topic, partition, start_ms, end_ms):
    """Locate the time window and reject a start that has dropped out of retention."""
    tp = TopicPartition(topic, partition)
    low, high = consumer.get_watermark_offsets(tp, timeout=20)
    start = offset_for_time(consumer, topic, start_ms, partition)
    end = offset_for_time(consumer, topic, end_ms, partition)
    start = high if start < 0 else start
    end = high if end < 0 else end
    if not 0 <= low <= start <= end <= high:
        raise RuntimeError(f"{topic}[{partition}] has inconsistent window [{start}, {end}) and watermarks [{low}, {high})")
    if low > 0 and start == low:
        if low == high or retained_timestamp(consumer, topic, partition, low) > start_ms:
            raise RuntimeError(f"{topic}[{partition}] window start {start_ms} is outside Kafka retention (low offset {low})")
    return start, end
