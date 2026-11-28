from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip('confluent_kafka')
from confluent_kafka import KafkaError, KafkaException

from scripts import kafka_offsets


def result(offset, error=None):
    return [SimpleNamespace(offset=offset, error=error)]


@pytest.fixture
def no_wait(monkeypatch):
    sleep = Mock()
    monkeypatch.setattr(kafka_offsets.time, 'sleep', sleep)
    return sleep


@pytest.mark.parametrize('code', [KafkaError._TRANSPORT, KafkaError._DESTROY_BROKER])
def test_transport_error_recreates_consumer_and_resolves_both_bounds(monkeypatch, no_wait, code):
    first, second = Mock(), Mock()
    first.offsets_for_times.side_effect = [result(100), KafkaException(KafkaError(code))]
    second.offsets_for_times.side_effect = [result(105), result(206)]
    monkeypatch.setattr(kafka_offsets, 'Consumer', Mock(side_effect=[first, second]))

    consumer, bounds = kafka_offsets.open_shard({}, 'topic', 1000, 2000, 2, 3)

    assert consumer is second
    assert bounds == (105, 206, 171, 206)
    assert [call.args[0][0].offset for call in second.offsets_for_times.call_args_list] == [1000, 2000]
    first.close.assert_called_once_with()
    second.close.assert_not_called()
    no_wait.assert_called_once()


def test_transient_partition_error_retries_with_a_bound(monkeypatch, no_wait):
    clients = [Mock() for _ in range(3)]
    for consumer in clients:
        consumer.offsets_for_times.return_value = result(-1, KafkaError(KafkaError._TRANSPORT))
    monkeypatch.setattr(kafka_offsets, 'OFFSET_ATTEMPTS', 3)
    monkeypatch.setattr(kafka_offsets, 'Consumer', Mock(side_effect=clients))

    with pytest.raises(KafkaException):
        kafka_offsets.open_shard({}, 'topic', 1000, 2000, 0, 3)

    assert no_wait.call_count == 2
    for consumer in clients:
        consumer.close.assert_called_once_with()


def test_permanent_error_stops_without_retry(monkeypatch, no_wait):
    consumer = Mock()
    error = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    consumer.offsets_for_times.side_effect = error
    monkeypatch.setattr(kafka_offsets, 'Consumer', Mock(return_value=consumer))

    with pytest.raises(KafkaException) as caught:
        kafka_offsets.open_shard({}, 'topic', 1000, 2000, 0, 3)

    assert caught.value is error
    consumer.close.assert_called_once_with()
    no_wait.assert_not_called()


def test_absent_end_uses_broker_high_watermark():
    consumer = Mock()
    consumer.offsets_for_times.side_effect = [result(100), result(-1)]
    consumer.get_watermark_offsets.return_value = (10, 201)

    assert kafka_offsets.compute_shard_range(consumer, 'topic', 1000, 2000, 2, 3) == (100, 201, 166, 201)


def test_empty_window_is_an_error_for_every_consumer(monkeypatch, no_wait):
    consumer = Mock()
    consumer.offsets_for_times.side_effect = [result(100), result(100)]
    monkeypatch.setattr(kafka_offsets, 'Consumer', Mock(return_value=consumer))

    with pytest.raises(RuntimeError, match='empty or reversed offset range'):
        kafka_offsets.open_shard({}, 'topic', 1000, 2000, 0, 3)

    consumer.close.assert_called_once_with()
    no_wait.assert_not_called()


def test_planning_does_not_accept_a_retention_truncated_window(monkeypatch):
    consumer = Mock()
    consumer.get_watermark_offsets.return_value = (100, 180)
    consumer.offsets_for_times.side_effect = [result(100), result(160)]
    monkeypatch.setattr(kafka_offsets, "retained_timestamp", Mock(return_value=1100))
    with pytest.raises(RuntimeError, match="outside Kafka retention"):
        kafka_offsets.partition_window(consumer, "topic", 2, 1000, 2000)
    assert [call.args[0][0].partition for call in consumer.offsets_for_times.call_args_list] == [2, 2]


def test_planned_shard_refuses_to_move_the_requested_offsets(monkeypatch):
    consumer = Mock()
    consumer.get_watermark_offsets.return_value = (105, 200)
    monkeypatch.setattr(kafka_offsets, "Consumer", Mock(return_value=consumer))
    with pytest.raises(RuntimeError, match="outside the broker range"):
        kafka_offsets.open_planned_shard({}, "topic", 3, 100, 150)
    assert consumer.get_watermark_offsets.call_args.args[0].partition == 3
    consumer.close.assert_called_once_with()
