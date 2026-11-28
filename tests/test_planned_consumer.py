import sys
from unittest.mock import Mock

import pytest

pytest.importorskip("confluent_kafka")
pq = pytest.importorskip("pyarrow.parquet")
from scripts import consume_json


@pytest.mark.parametrize("payload,limit,reason", [
    (b"{}", "0", None),
    (b"{}", "1", "incomplete shard"),
    (b"invalid-json", "0", "decoding errors"),
])
def test_planned_json_shard_needs_full_range_and_successful_decodes(tmp_path, monkeypatch, payload, limit, reason):
    file = tmp_path / "out.parquet"
    argv = [
        "consume_json", "--topic", "certstream_domains", "--group", "test",
        "--partition", "3", "--start-ms", "1", "--end-ms", "2",
        "--start-offset", "10", "--end-offset", "12",
        "--max-msgs", limit, "--out-obs", str(file),
    ]
    consumer = Mock()
    consumer.poll.side_effect = [
        Mock(offset=Mock(return_value=offset), value=Mock(return_value=payload), error=Mock(return_value=None))
        for offset in (10, 11)
    ]
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(consume_json, "open_planned_shard", Mock(return_value=(consumer, (10, 12, 10, 12))))
    if reason is None:
        consume_json.main()
        assert pq.read_metadata(file).num_rows == 2
    else:
        with pytest.raises(RuntimeError, match=reason):
            consume_json.main()
    assert consumer.assign.call_args.args[0][0].partition == 3
    assert consumer.assign.call_args.args[0][0].offset == 10
    consumer.close.assert_called_once()
