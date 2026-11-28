from datetime import datetime

import pytest

from scripts.snapshot_window import snapshot_window


@pytest.mark.parametrize(('now', 'schedule', 'tag'), [
    ('2026-11-19T13:45:08Z', '30 4 * * *', 'snap-2026-11-19-00'),
    ('2026-11-19T23:09:20Z', '30 16 * * *', 'snap-2026-11-19-12'),
    ('2026-11-24T00:08:44Z', '30 12 * * *', 'snap-2026-11-23-12'),
    ('2026-11-19T13:45:08Z', '30 0 * * *', 'snap-2026-11-19-00'),
])
def test_delayed_run_keeps_its_scheduled_snapshot(now, schedule, tag):
    window = snapshot_window(datetime.fromisoformat(now), schedule=schedule)
    assert window['tag'] == tag
    assert window['end_ms'] - window['start_ms'] == 12 * 3600 * 1000


def test_explicit_retry_window_keeps_day_and_hour():
    now = datetime.fromisoformat('2026-11-24T00:08:44Z')
    window = snapshot_window(now, day='2026-11-23', hour='12', hours=6)
    assert window['tag'] == 'snap-2026-11-23-12'
    assert window['end_ms'] - window['start_ms'] == 6 * 3600 * 1000


def test_manual_run_without_inputs_uses_latest_utc_boundary():
    now = datetime.fromisoformat('2026-11-19T13:45:08Z')
    assert snapshot_window(now)['tag'] == 'snap-2026-11-19-12'
