"""Resolve a snapshot window for the consume and missing-shard workflows."""

import os
from datetime import date, datetime, timedelta, timezone


def snapshot_window(now, schedule='', day='', hour='', hours=12):
    anchor = now
    if schedule:
        minute, cron_hour, *_ = schedule.split()
        anchor = now.replace(hour=int(cron_hour), minute=int(minute), second=0, microsecond=0)
        # A delayed evening workflow can start after midnight UTC.
        if anchor > now:
            anchor -= timedelta(days=1)

    day = date.fromisoformat(day) if day else anchor.date()
    hour = hour or ('00' if anchor.hour < 12 else '12')
    if hour not in ('00', '12'):
        raise ValueError(f'snapshot hour must be 00 or 12, got {hour!r}')
    if hours <= 0:
        raise ValueError('window size must be positive')

    end = datetime(day.year, day.month, day.day, int(hour), tzinfo=timezone.utc)
    end_ms = int(end.timestamp()) * 1000
    return {
        'day': day.isoformat(),
        'hour': hour,
        'tag': f'snap-{day}-{hour}',
        'start_ms': end_ms - hours * 3600 * 1000,
        'end_ms': end_ms,
    }


if __name__ == '__main__':
    window = snapshot_window(
        datetime.now(timezone.utc),
        schedule=os.environ.get('SCHEDULE', ''),
        day=os.environ.get('DAY_INPUT', ''),
        hour=os.environ.get('HOUR_INPUT', ''),
        hours=int(os.environ.get('WINDOW_HOURS', '12')),
    )
    for key, value in window.items():
        print(f'{key}={value}')
