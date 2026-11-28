"""Resolve the offset range before starting a Zonestream shard consumer."""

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


def offset_for_time(consumer, topic, timestamp):
    partitions = consumer.offsets_for_times(
        [TopicPartition(topic, 0, timestamp)], timeout=30.0,
    )
    if not partitions:
        return -1
    result = partitions[0]
    if result.error is not None:
        raise KafkaException(result.error)
    return result.offset


def compute_shard_range(consumer, topic, start_ms, end_ms, shard_idx, shard_count):
    """Return the full window and this shard's half-open offset range."""
    start = offset_for_time(consumer, topic, start_ms)
    if start < 0:
        raise RuntimeError(f"could not resolve start offset for ts={start_ms}")
    end = offset_for_time(consumer, topic, end_ms)
    if end < 0:
        _, end = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10.0)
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


def open_shard(conf, topic, start_ms, end_ms, shard_idx, shard_count):
    """Resolve the entire range on a fresh consumer after a transient failure."""
    for attempt in range(1, OFFSET_ATTEMPTS + 1):
        consumer = Consumer(conf)
        try:
            offsets = compute_shard_range(consumer, topic, start_ms, end_ms, shard_idx, shard_count)
        except BaseException as exc:
            consumer.close()
            if not isinstance(exc, KafkaException) or attempt == OFFSET_ATTEMPTS:
                raise
            error = exc.args[0]
            if error.fatal() or (error.code() not in TRANSIENT_ERRORS and not error.retriable()):
                raise
            # Jitter staggers the reconnects from the parallel shard jobs.
            delay = min(2 ** (attempt - 1), 8) + random.random()
            print(
                f"[{topic} shard {shard_idx}/{shard_count}] offset lookup attempt "
                f"{attempt}/{OFFSET_ATTEMPTS} failed ({error.name()}), retrying in {delay:.1f}s",
                file=sys.stderr, flush=True,
            )
            time.sleep(delay)
        else:
            return consumer, offsets
