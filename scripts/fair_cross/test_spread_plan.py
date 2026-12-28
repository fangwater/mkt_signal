import copy
import datetime as dt
import unittest

from spread_plan import make

HISTORY = ['2026-09-23', '2026-09-24', '2026-09-25', '2026-09-28', '2026-09-29']
DAY = '2026-09-30'


def sample():
    plan = dict(assets=[dict(symbol=str(i)+'USDT', contracts=[dict(enabled=True)]*3) for i in range(10)])
    rows = [dict(day=day, symbol=str(i), venue='Gate', session='regular', starts=15,
                 low=3, high=3, low_flip=2, high_flip=1, k_width=i+2, width=5.)
            for day in HISTORY for i in range(10)]
    return plan, rows


class SpreadPlan(unittest.TestCase):
    def test_future_and_excluded_venue(self):
        plan, rows = sample()
        result = make(DAY, HISTORY, plan, rows)
        self.assertEqual(len(result['windows']), 10)
        self.assertEqual([w['symbol'] for w in result['windows'] if w['history']['selected']],
                         ['8USDT', '9USDT'])
        self.assertTrue(all(w['venue'] == 1 for w in result['windows']))
        self.assertEqual(result, make(DAY, HISTORY, plan, rows + [dict(day=DAY), dict(day='2026-10-01')]))
        plan['assets'][-1]['contracts'] = [dict(enabled=True), dict(enabled=False), dict(enabled=True)]
        result = make(DAY, HISTORY, plan, rows)
        self.assertEqual(len(result['windows']), 9)
        self.assertFalse(any(w['history']['selected'] for w in result['windows']))

    def test_no_round_trip_no_priority(self):
        plan, rows = sample()
        for field, value in [('high_flip', 0), ('low_flip', 0), ('k_width', None), ('width', None)]:
            t = [dict(r, **{field: value}) if r['symbol'] == '9' else r for r in rows]
            self.assertFalse(any(w['history']['selected'] for w in make(DAY,HISTORY,plan,t)['windows']))

    def test_reject_duplicate_inconsistent_or_missing_data(self):
        p, rows = sample()
        for bad in (rows+rows[:1], rows[:-10], [dict(rows[0], low_flip=4)]+rows[1:]):
            with self.assertRaises(ValueError):
                make(DAY, HISTORY, p, bad)
        for days in (HISTORY[:-1]+[DAY], HISTORY[:-1], list(reversed(HISTORY))):
            with self.assertRaises(ValueError):
                make(DAY, days, p, rows)

    def test_scheduled_hours_with_daylight_saving(self):
        plan, rows = sample()
        for day, hour in [(DAY,14), ('2026-12-01',15)]:
            when = dt.date.fromisoformat(day)
            past = sorted((when-dt.timedelta(days=n)).isoformat() for n in range(1,6))
            data = copy.deepcopy(rows)
            for row in data:
                row['day'] = past[HISTORY.index(row['day'])]
            w = make(day,past,plan,data)['windows'][0]
            self.assertEqual(dt.datetime.fromtimestamp(w['start_us']/1e6,dt.timezone.utc).hour,hour)
            self.assertEqual(w['end_us']-w['start_us'], 270*60_000_000)
