import datetime
import importlib.util
from pathlib import Path
import unittest

REPO = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location('ab', REPO / 'tools/bench/ab.py')
ab = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ab)


class Classify(unittest.TestCase):
    def test_metric_classes(self):
        cases = {
            'peak_heap_steady_bytes': 'peak_heap', 'reopen_peak_heap_bytes': 'peak_heap',
            'settled_heap_bytes': 'settled_heap', 'engine_heap_mib': 'settled_heap',
            'stored_bytes': 'stored', 'stored_mib': 'stored', 'load_stored_bytes': 'stored',
            'write_amp': 'work', 'steady_flush_bytes_per_logical_byte': 'work',
            'compaction_input_bytes': 'work', 'decoded_bytes_per_get': 'work',
            'write_locks_per_event': 'work', 'checkpoint_bytes_total': 'work',
            'ops_s': 'rate', 'mib_s': 'rate', 'steady_events_s': 'rate',
            'reopened_gets_s': 'rate', 'win0_scan_entries_s': 'rate',
            'wall_s': 'timing', 'p99_us': 'timing',
            'cpu_total_s': 'timing', 'steady_cpu_us_per_event': 'timing',
        }
        for metric, cls in cases.items():
            self.assertEqual(ab.classify(metric)[0], cls, metric)

    def test_unclassified_metrics_get_no_verdict(self):
        for metric in ('max_us', 'checkpoint_stall_max_ms', 'longest_writer_stall_ns',
                       'generate_us', 'prepare_cpu_s', 'records', 'baseline_rss_mib', 'engine_footprint_mib', 'checkpoints'):
            self.assertIsNone(ab.classify(metric)[0], metric)
            self.assertEqual(ab.judge(metric, [1, 2, 3], [10, 20, 30])['verdict'], '')

    def test_polarity(self):
        self.assertEqual(ab.judge('ops_s', [100, 101, 99] * 2, [120, 121, 119] * 2)['verdict'], 'better')
        self.assertEqual(ab.judge('ops_s', [120, 121, 119] * 2, [100, 101, 99] * 2)['verdict'], 'worse')
        self.assertEqual(ab.judge('wall_s', [100, 101, 99] * 2, [120, 121, 119] * 2)['verdict'], 'worse')
        self.assertEqual(ab.judge('stored_bytes', [100] * 3, [80] * 3)['verdict'], 'better')


class Rules(unittest.TestCase):
    def test_overlapping_ranges_give_no_signal(self):
        # Medians 20% apart, but the variant's range covers the base median.
        row = ab.judge('write_amp', [10, 10, 10], [9, 12, 13])
        self.assertEqual(row['verdict'], 'no signal')
        self.assertAlmostEqual(row['delta_pct'], 20.0)

    def test_thresholds_per_class(self):
        self.assertEqual(ab.judge('stored_bytes', [1000] * 3, [1011] * 3)['verdict'], 'worse')
        self.assertEqual(ab.judge('stored_bytes', [1000] * 3, [1009] * 3)['verdict'], 'no signal')
        self.assertEqual(ab.judge('write_amp', [100] * 3, [109] * 3)['verdict'], 'no signal')
        self.assertEqual(ab.judge('write_amp', [100] * 3, [110] * 3)['verdict'], 'worse')
        self.assertEqual(ab.judge('settled_heap_bytes', [100] * 3, [102] * 3)['verdict'], 'worse')
        self.assertEqual(ab.judge('peak_heap_bytes', [100] * 3, [109] * 3)['verdict'], 'no signal')

    def test_timings_need_three_times_the_cov(self):
        base, variant = [96, 100, 104], [106, 110, 114]   # CoV 4%, apart by 10%
        self.assertEqual(ab.judge('wall_s', base * 2, variant * 2)['verdict'], 'no signal')
        self.assertEqual(ab.judge('wall_s', [99, 100, 101] * 2, [109, 110, 111] * 2)['verdict'], 'worse')
        # Work metrics have no CoV rule.
        self.assertEqual(ab.judge('write_amp', [90, 100, 104], [111, 115, 125])['verdict'], 'worse')

    def test_noisy_flag(self):
        self.assertTrue(ab.judge('wall_s', [90, 100, 110], [100] * 3)['noisy'])
        self.assertFalse(ab.judge('wall_s', [99, 100, 101], [100] * 3)['noisy'])

    def test_one_run_per_side_is_too_few(self):
        self.assertEqual(ab.judge('wall_s', [1], [2, 2])['verdict'], 'too few runs')

    def test_zero_medians(self):
        self.assertEqual(ab.judge('compaction_input_bytes', [0] * 3, [0] * 3)['verdict'], 'no signal')
        self.assertEqual(ab.judge('compaction_input_bytes', [0] * 3, [5] * 3)['verdict'], 'worse')


class Exclusion(unittest.TestCase):
    def test_flagged_runs_are_left_out(self):
        key = ('C', 'tessera', 'load', 'ops_s')
        runs = [{'side': 'base', 'excluded': '', 'rows': [(key, 100.0)]},
                {'side': 'variant', 'excluded': '', 'rows': [(key, 101.0)]},
                {'side': 'variant', 'excluded': 'exit 1', 'rows': [(key, 900.0)]},
                {'side': 'base', 'excluded': '', 'rows': [(key, 102.0)]}]
        self.assertEqual(ab.collect(runs)[key], {'base': [100.0], 'variant': [101.0]})

    def test_three_rounds_and_duplicate_rows_cannot_decide_a_timing(self):
        key = ('C', 'tessera', 'load', 'ops_s')
        runs = [{'side': side, 'excluded': '', 'rows': [(key, value)] * 2}
                for side, value in [('base', 1), ('variant', 2)]] * 3
        sides = ab.collect(runs)[key]
        self.assertEqual(ab.judge('ops_s', **sides)['verdict'], 'too few runs')

    def test_three_sides_take_every_position_twice(self):
        orders = list(ab.orders('abc', 6))
        self.assertEqual(len(set(orders)), 6)
        for position in zip(*orders):
            self.assertEqual(sorted(position), list('aabbcc'))

    def test_control_must_agree(self):
        key = ('C', 'tessera', 'load', 'ops_s')
        meta = dict(command='', control=True)
        runs = []
        for side, value in [('base', 1), ('variant', 2), ('third', 2)]:
            root = 'base' if side == 'third' else side
            meta[side] = dict(root=root, env={}, label=root, commit=root)
            runs.append(dict(side=side, excluded='', dir='', rows=[(key, value)]))
        rows, _ = ab.results_table(meta, runs * 6)
        self.assertCountEqual([r['verdict'] for r in rows], ['control', 'no signal'])

    def test_sleep_and_wake_entries_in_the_window(self):
        log = ('2026-11-25 20:34:49 +0530 Wake Requests       \t[process=dasd]\n'
               '2026-11-25 20:39:02 +0530 Wake                \tWake from Deep Idle\n'
               '2026-11-25 20:39:02 +0530 WakeDetails         \tDriverReason\n'
               '2026-11-25 21:00:00 +0530 Sleep               \tEntering Sleep\n')
        tz = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
        start = datetime.datetime(2026, 11, 25, 20, 30, tzinfo=tz)
        end = datetime.datetime(2026, 11, 25, 20, 45, tzinfo=tz)
        self.assertEqual(ab.sleep_events(log, start, end), ['2026-11-25 20:39:02 +0530 Wake'])
        self.assertEqual(ab.sleep_events(log, end, end), [])


if __name__ == '__main__':
    unittest.main()
