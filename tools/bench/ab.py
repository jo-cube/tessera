#!/usr/bin/env python3
"""Interleaved A/B runs of tools/bench/run.sh, judged by fixed rules.

  ab.py BASE VARIANT [THIRD | --control] [--reps N] [--base-env K=V ...] [--variant-env K=V ...] -- ARGS
  ab.py --report DIR

A side is a commit-ish, checked out as a detached worktree under target/ab/
and removed afterwards, or the path of an existing checkout. Standard library
only (3.9+). See tools/bench/README.md.
"""
import argparse
import csv
import datetime
import itertools
import json
import math
import os
from pathlib import Path
import re
import shlex
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]

# Metric classes, first match wins: (class, name pattern, minimum difference %).
# Rates are higher-is-better; every other class is lower-is-better.
CLASSES = [
    ('peak_heap', r'peak_heap', 10.0),
    ('settled_heap', r'settled_heap|engine_heap|heap_bytes', 2.0),
    ('stored', r'stored_(bytes|mib)|checkpoint_dir_bytes|accounted_run_bytes', 1.0),
    ('work', r'write_amp|per_logical_byte|compaction_\w*(bytes|mib)|flush_(bytes|mib)'
             r'|decoded_bytes|probes|locks_per|checkpoint_bytes', 10.0),
    ('rate', r'(ops|mib|events|records|rec|gets|entries|reads)_s$', 3.0),
    ('timing', r'_(s|ms|us|ns)$|cpu|_us_', 3.0),
]
# Classes whose difference must also exceed this multiple of the larger CoV.
COV_RULE = {'rate': 3.0, 'timing': 3.0}
NOISY_COV = 5.0
SLEEP_EVENTS = {'Sleep', 'Wake', 'DarkWake'}


def classify(metric):
    """Returns (class, threshold %) for a metric name, or (None, None)."""
    if (re.search(r'(^|_)(max|longest)(_|$)', metric)
            or metric.startswith(('generate_', 'prepare_', 'baseline_'))
            or metric in ('cache_probes', 'steady_target_ops_s')):
        return None, None
    for name, pattern, threshold in CLASSES:
        if re.search(pattern, metric):
            return name, threshold
    return None, None


def higher_is_better(cls):
    return cls == 'rate'


def cov(values):
    """Coefficient of variation in percent (sample standard deviation)."""
    if len(values) < 2:
        return 0.0
    mean = statistics.mean(values)
    sd = statistics.stdev(values)
    if mean == 0:
        return 0.0 if sd == 0 else math.inf
    return 100.0 * sd / abs(mean)


def delta_pct(base, variant):
    if base == 0:
        return 0.0 if variant == 0 else math.copysign(math.inf, variant)
    return 100.0 * (variant - base) / abs(base)


def judge(metric, base, variant):
    """Judges one metric's replicate values: a dict for ab.csv and ab.md."""
    cls, threshold = classify(metric)
    row = {'class': cls or '', 'base': base, 'variant': variant,
           'base_median': statistics.median(base), 'variant_median': statistics.median(variant),
           'base_cov': cov(base), 'variant_cov': cov(variant)}
    row['delta_pct'] = delta_pct(row['base_median'], row['variant_median'])
    largest_cov = max(row['base_cov'], row['variant_cov'])
    row['noisy'] = largest_cov > NOISY_COV
    if cls is None:
        row['verdict'] = ''
        return row
    if min(len(base), len(variant)) < (6 if cls in COV_RULE else 2):
        row['verdict'] = 'too few runs'
        return row
    mb, mv, delta = row['base_median'], row['variant_median'], abs(row['delta_pct'])
    apart = not min(base) <= mv <= max(base) and not min(variant) <= mb <= max(variant)
    large = delta >= threshold and delta > COV_RULE.get(cls, 0.0) * largest_cov
    if not (apart and large):
        row['verdict'] = 'no signal'
    else:
        row['verdict'] = 'better' if (mv > mb) == higher_is_better(cls) else 'worse'
    return row


def orders(sides, rounds):
    a, b, *third = sides
    cycle = [(a, b), (b, a)]
    if third:
        c, = third
        cycle = [(a, b, c), (c, b, a), (b, c, a), (a, c, b), (c, a, b), (b, a, c)]
    for i in range(rounds):
        yield cycle[i % len(cycle)]


def collect(runs, sides=('base', 'variant')):
    """Each complete round contributes at most one observation per side."""
    values = {}
    for i in range(0, len(runs), len(sides)):
        group = runs[i:i + len(sides)]
        if {run['side'] for run in group} != set(sides) or any(r['excluded'] for r in group):
            continue
        samples = {}
        for run in group:
            for key, value in run['rows']:
                samples.setdefault(key, {}).setdefault(run['side'], []).append(value)
        for key, cells in samples.items():
            if len(cells) == len(sides):
                pairs = values.setdefault(key, {side: [] for side in sides})
                for side, sample in cells.items():
                    pairs[side].append(statistics.median(sample))
    return values


def read_results(path):
    rows = []
    with open(path, newline='') as f:
        for r in csv.DictReader(f):
            try:
                value = int(r['value']) if r['value'].isdecimal() else float(r['value'])
            except (AttributeError, ValueError):
                continue
            if math.isfinite(value):
                rows.append(((r['dataset'], r['engine'], r['case'], r['metric']), value))
    return rows


def sleep_events(log, start, end):
    """Sleep and wake entries of `pmset -g log` text between two aware datetimes."""
    found = []
    for line in log.splitlines():
        head = line.split('\t', 1)[0]
        if len(head) < 26 or not re.match(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d{4} ', head):
            continue
        if head[26:].strip() not in SLEEP_EVENTS:
            continue
        when = datetime.datetime.strptime(head[:25], '%Y-%m-%d %H:%M:%S %z')
        if start <= when <= end:
            found.append(' '.join(head.split()))
    return found


def git(*args, cwd=ROOT):
    return subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


def parse_env(pairs):
    env = {}
    for pair in pairs:
        key, sep, value = pair.partition('=')
        if not sep or not key:
            sys.exit(f'expected K=V, got {pair!r}')
        env[key] = value
    return env


def fmt(x):
    if math.isinf(x):
        return 'inf'
    return f'{x:.4g}' if abs(x) < 1e6 else f'{x:.0f}'


def results_table(meta, runs):
    """Judges every metric and returns (rows, markdown)."""
    sides = [s for s in ('base', 'variant', 'third') if s in meta]
    rows = []
    for key, samples in sorted(collect(runs, sides).items()):
        for a, b in itertools.combinations(sides, 2):
            if meta.get('control') and a == 'variant':
                continue
            row = judge(key[3], samples[a], samples[b])
            if row['class'] and all(meta[a].get(k) == meta[b].get(k) for k in ('root', 'commit', 'env')):
                row['verdict'] = 'control'
            if meta.get('control') and b == 'variant' and row['verdict'] in ('better', 'worse'):
                repeat = judge(key[3], samples['third'], samples[b])
                noise = judge(key[3], samples[a], samples['third'])
                if repeat['verdict'] != row['verdict'] or noise['verdict'] != 'no signal':
                    row['verdict'] = 'no signal'
            rows.append(dict(zip(('dataset', 'engine', 'case', 'metric'), key),
                             comparison=f'{a}/{b}', **row))
    rows.sort(key=lambda r: (r['verdict'] not in ('better', 'worse'), -abs(r['delta_pct'])))
    counts = {v: sum(r['verdict'] == v for r in rows)
              for v in ('better', 'worse', 'no signal', 'too few runs', 'control')}
    noisy = sum(r['noisy'] and bool(r['class']) for r in rows)
    lines = ['# Benchmark comparison', '', f"`{meta['command']}`", '']
    for side in sides:
        m = meta[side]
        env = ' '.join(f'{k}={v}' for k, v in sorted(m['env'].items())) or '(none)'
        lines.append(f"- {side}: `{m['label']}` = `{m['commit']}`, env {env}")
    lines += ['', '| # | side | dir | excluded |', '|---|---|---|---|']
    for i, run in enumerate(runs, 1):
        lines.append(f"| {i} | {run['side']} | {run['dir']} | {run['excluded'] or ''} |")
    lines += ['', ', '.join(f'{n} {v}' for v, n in counts.items()) + f', {noisy} noisy.', '',
              '| comparison | dataset | engine | case | metric | class | first median [range] | '
              'second median [range] | delta % | max CoV % | verdict |',
              '|---|---|---|---|---|---|---|---|---|---|---|']
    for r in rows:
        verdict = r['verdict'] + (' (noisy)' if r['noisy'] and r['class'] else '')
        lines.append(
            f"| {r['comparison']} | {r['dataset']} | {r['engine']} | {r['case']} | {r['metric']} | {r['class']} "
            f"| {fmt(r['base_median'])} [{fmt(min(r['base']))}–{fmt(max(r['base']))}] "
            f"| {fmt(r['variant_median'])} [{fmt(min(r['variant']))}–{fmt(max(r['variant']))}] "
            f"| {r['delta_pct']:+.1f} | {max(r['base_cov'], r['variant_cov']):.1f} | {verdict} |")
    return rows, '\n'.join(lines) + '\n'


def write_outputs(out, meta, runs):
    for run in runs:
        results = out / run['dir'] / 'results.csv'
        run['rows'] = read_results(results) if results.exists() else []
        if not run['rows'] and not run['excluded']:
            run['excluded'] = 'missing results'
    rows, markdown = results_table(meta, runs)
    fields = ['comparison', 'dataset', 'engine', 'case', 'metric', 'class', 'base_n', 'base_median',
              'base_min', 'base_max', 'base_cov', 'variant_n', 'variant_median', 'variant_min',
              'variant_max', 'variant_cov', 'delta_pct', 'verdict', 'noisy']
    with open(out / 'ab.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fields, extrasaction='ignore')
        w.writeheader()
        for r in rows:
            for side in ('base', 'variant'):
                r[f'{side}_n'], r[f'{side}_min'] = len(r[side]), min(r[side])
                r[f'{side}_max'] = max(r[side])
            w.writerow(r)
    (out / 'ab.md').write_text(markdown)
    return markdown


def prepare(spec, out, name, made):
    """Returns (root, commit) for a side, adding a worktree for a commit-ish."""
    path = Path(spec)
    if path.is_dir():
        root = path.resolve()
        if 'TESSERA_BENCH_OUT' not in (root / 'tools/bench/run.sh').read_text():
            sys.exit(f'{root}/tools/bench/run.sh does not support TESSERA_BENCH_OUT')
        return root, git('rev-parse', 'HEAD', cwd=root)
    commit = git('rev-parse', '--verify', f'{spec}^{{commit}}')
    for root, made_commit in made:
        if made_commit == commit:
            return root, commit
    root = out / f'wt-{name}'
    git('worktree', 'add', '--detach', str(root), commit)
    made.append((root, commit))
    script = root / 'tools/bench/run.sh'
    if 'TESSERA_BENCH_OUT' not in script.read_text():
        sys.exit(f'{spec} lacks TESSERA_BENCH_OUT support')
    return root, commit


def power():
    source = subprocess.check_output(['pmset', '-g', 'ps'], text=True).splitlines()[0]
    settings = subprocess.check_output(['pmset', '-g'], text=True)
    low = next((v.split()[-1] for v in settings.splitlines() if 'lowpowermode' in v), None)
    return source, low


def run_all(args):
    stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
    out = ROOT / 'target/ab' / stamp
    out.mkdir(parents=True)
    command = ' '.join(shlex.quote(a) for a in ['tools/bench/ab.py', *sys.argv[1:]])
    inherited = [f'{k}={shlex.quote(v)}' for k, v in sorted(os.environ.items())
                 if k.startswith('TESSERA_BENCH_')]
    command = ' '.join([*inherited, command])
    made = []
    meta = {'command': command, 'run_args': args.run_args, 'runs': []}
    sides = ['base', 'variant']
    meta['control'] = args.control
    if args.third or args.control:
        sides.append('third')
    try:
        for side in sides:
            if side == 'third' and args.control:
                meta[side] = meta['base']
                continue
            spec = getattr(args, side)
            root, commit = prepare(spec, out, side, made)
            meta[side] = {'label': spec, 'commit': commit, 'root': str(root),
                          'env': parse_env(getattr(args, side + '_env'))}
        order = list(itertools.chain.from_iterable(orders(sides, args.reps)))
        meta['power'] = [power()]
        for i, side in enumerate(order, 1):
            name = f'run{i:02d}-{side}'
            env = dict(os.environ, **meta[side]['env'], TESSERA_BENCH_OUT=str(out / name))
            script = Path(meta[side]['root']) / 'tools/bench/run.sh'
            print(f'[ab] {i}/{len(order)} {side}', file=sys.stderr, flush=True)
            start = datetime.datetime.now().astimezone().replace(microsecond=0)
            with open(out / f'{name}.log', 'w') as log:
                status = subprocess.run(['caffeinate', '-i', str(script), *args.run_args],
                                        env=env, stdout=log, stderr=subprocess.STDOUT).returncode
            end = datetime.datetime.now().astimezone()
            meta['runs'].append({'side': side, 'dir': name, 'start': start.isoformat(),
                                 'end': end.isoformat(), 'excluded': f'exit {status}' if status else ''})
            meta['power'].append(power())
            if status or meta['power'][-1] != meta['power'][0]:
                break
        log = subprocess.check_output(['pmset', '-g', 'log'], text=True)
        for run in meta['runs']:
            events = sleep_events(log, datetime.datetime.fromisoformat(run['start']),
                                  datetime.datetime.fromisoformat(run['end']))
            if meta['power'][-1] != meta['power'][0]:
                run['excluded'] = 'power state changed'
            elif events:
                run['excluded'] = '; '.join(events)
    finally:
        (out / 'meta.json').write_text(json.dumps(meta, indent=1) + '\n')
        for root, _ in made:
            git('worktree', 'remove', '--force', str(root))
    print(write_outputs(out, meta, meta['runs']))
    if not collect(meta['runs'], sides):
        sys.exit(f'no comparable measurements, see {out}/ab.md')
    print(f'[ab] results in {out}', file=sys.stderr)
    if any(run['excluded'] for run in meta['runs']):
        sys.exit('incomplete comparison, see ab.md')


def main():
    if len(sys.argv) == 3 and sys.argv[1] == '--report':
        out = Path(sys.argv[2])
        meta = json.loads((out / 'meta.json').read_text())
        print(write_outputs(out, meta, meta['runs']))
        return
    argv = sys.argv[1:]
    if '--' not in argv:
        sys.exit(__doc__)
    split = argv.index('--')
    p = argparse.ArgumentParser(usage=__doc__)
    p.add_argument('base')
    p.add_argument('variant')
    p.add_argument('third', nargs='?')
    p.add_argument('--control', action='store_true', help='repeat the base in every round')
    p.add_argument('--third-env', action='append', default=[])
    p.add_argument('--reps', type=int, default=6)
    p.add_argument('--base-env', action='append', default=[])
    p.add_argument('--variant-env', action='append', default=[])
    args = p.parse_args(argv[:split])
    args.run_args = argv[split + 1:]
    if args.control and args.third or args.third_env and not args.third:
        p.error('choose a third version with optional --third-env, or --control')
    if args.reps < 1:
        sys.exit('--reps must be at least 1')
    run_all(args)


if __name__ == '__main__':
    main()
