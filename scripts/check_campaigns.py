"""Reconcile published summaries with individual records, without starting any processes.

This checks coverage, consistency and reported outcomes. To re-execute the
linearizability model and disk faults, use the corresponding replay commands.
"""
import argparse
from collections import Counter
from datetime import datetime
import gzip
from itertools import combinations
import json
from pathlib import Path
import re
import sys

from sim_summary import aggregate

ROOT = Path(__file__).resolve().parent.parent / 'docs/evidence'
DEFECTS = ('vote_ignores_log', 'commit_old_term', 'no_truncate', 'vote_before_fsync', 'readindex_no_quorum')
FAULTS = ('split', 'isolate', 'bridge', 'kill', 'pause', 'powerloss', 'rolling', 'reply-loss')
CHECKS = ('linearizable', 'acknowledged_preserved', 'conserved', 'same_hash')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def simulation(path):
    for name in ['normal', *DEFECTS]:
        baseline = name == 'normal'
        count = 10000 if baseline else 2000
        with gzip.open(path / (name + '.jsonl.gz'), 'rt') as f:
            measured = aggregate((json.loads(record) for record in f), count, 200000)
        declared = json.loads((path / (name + '.json')).read_text())
        require(declared['tag'] == ('' if baseline else 'tmbug_' + name), name + ' tag mismatch')
        for metric, value in measured.items():
            require(value == declared[metric], name + ' summary mismatch in ' + metric)
        if baseline:
            require(measured['passes'] == count, 'baseline failure')
        else:
            caught = set(measured['violations']) - {'liveness', 'internal', 'PorcupineTimeout'}
            require(caught, name + ' had no safety witness')
        print(f"{name}: {measured['passes']}/{count} passed, {measured['violations']}")


def verify_partition(event):
    # The bridge node keeps all of its links. Each cut blocks both directions.
    members = set(range(1, 6))
    kind = event['kind']
    for active in combinations(members, 4 if kind == 'bridge' else 5):
        sides = [(event['leader'],)] if kind == 'isolate' else combinations(active, 2)
        for left in sides:
            cut = {f'{a}-{b}' for a in active for b in active if (a in left) != (b in left)}
            if len(cut) == len(event['links']) and cut == set(event['links']):
                return
    raise ValueError(f'invalid {kind} partition')


def verify_trial(row, seed, dirty=True):
    mixed = seed >= 10001
    mode = 'mixed' if mixed else FAULTS[seed-7001]
    duration = 180000 if mixed else 120000
    require((row['seed'], row['mode']) == (seed, mode), 'trial identity')
    require(row['duration_ms'] == duration and row['quiet_ms'] == 15000, 'duration')
    require(not row.get('error') and all(row[k] is True for k in CHECKS), 'failed check')
    require(row['unknown'] == row['timeouts'] == 0, 'unverified calls or timeouts')
    require(0 < row['acked_writes'] <= row['completed'] == row['register_ops'] + row['account_ops'], 'totals')
    require(min(row['register_ops'], row['account_ops'], row['histories']) > 0, 'missing workload')
    require(re.fullmatch('[0-9a-f]{64}', row['kv_sha256']), 'invalid replica digest')
    require(len(row['balances']) == 5 and sum(x['Value'] for x in row['balances']) == 500, 'account total')
    require(all(0 <= x['Value'] <= 500 and x['Version'] > 0 for x in row['balances']), 'account state')
    events = row['faults']
    require(len(events) == (duration - 30000)//9000, 'missing fault window')
    expected = Counter({k: 2 for k in FAULTS}) if mixed else Counter({mode: 10})
    require(Counter(e['kind'] for e in events) == expected, 'incomplete fault coverage')
    end = 15000
    for e in events:
        kind = e['kind']
        require(end <= e['start_ms'] <= e['end_ms'] <= duration - 15000, 'quiet period or overlap')
        end = e['end_ms']
        require(e['leader'] in range(1, 6), 'unobserved leader')
        if kind in ('split', 'bridge', 'isolate'):
            verify_partition(e)
        elif kind != 'rolling':
            require(len(e['targets']) == 1 and e['targets'][0] in range(1, 6), 'missing target')
        if kind == 'powerloss' and dirty:
            require(e.get('truncated_bytes', 0) >= e.get('pending_wal_bytes', 0) > 0, 'dirty WAL check')
        if kind == 'rolling':
            require(sorted(e['targets']) == [1, 2, 3, 4, 5], 'incomplete rolling restart')
        if kind == 'reply-loss':
            require(e['targets'] == [e['leader']] and e['dropped_replies'] > 0, 'missing leader reply loss')


def totals(path, seeds, suffix='', dirty=True, original=None):
    counts = Counter()
    for seed in seeds:
        name = f'seed-{seed:05d}{suffix}.json'
        data = json.loads((path / name).read_text())
        try:
            verify_trial(data, seed, dirty)
            if original:
                old = json.loads((original / name).read_text())
                require(datetime.fromisoformat(data['started_utc']) > datetime.fromisoformat(old['started_utc']),
                        'original trial reused')
                require([e['kind'] for e in data['faults']] == [e['kind'] for e in old['faults']],
                        'changed fault order')
        except (KeyError, ValueError) as e:
            raise ValueError(f'{seed}{suffix}: {e}') from e
        for key in ('completed', 'acked_writes', 'histories', 'unknown', 'timeouts', 'rpc_transport_retries'):
            counts[key] += data[key]
        for event in data['faults']:
            counts.update(faults=1, truncated_bytes=event.get('truncated_bytes', 0),
                          dropped_replies=event.get('dropped_replies', 0))
    return counts


def replay(path):
    seeds = range(10001, 10031)
    require({p.name for p in path.glob('*.json')} == {f'seed-{s}.json' for s in seeds}, 'mixed replay seed set')
    return totals(path, seeds, original=ROOT / 'chaos/raw')


def chaos(path, smoke_only=False):
    def group(label, seeds, suffix='', dirty=True):
        measured = totals(path, seeds, suffix, dirty)
        print(f'{label}: {len(seeds)} passes, {dict(measured)}')

    group('controls', range(7001, 7009), dirty=False)
    if not smoke_only:
        group('dirty control', [7006], '-wal')
        group('mixed', range(10001, 10031))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('subset', nargs='?', choices=('sim', 'smoke', 'chaos', 'replay', 'all'), default='all')
    args = parser.parse_args()
    try:
        if args.subset in ('sim', 'all'):
            simulation(ROOT / 'sim')
        if args.subset in ('smoke', 'chaos', 'all'):
            chaos(ROOT / 'chaos/raw', args.subset == 'smoke')
        if args.subset in ('replay', 'chaos', 'all'):
            print('mixed replay: 30 passes,', dict(replay(ROOT / 'chaos/replay')))
    except (OSError, ValueError, KeyError, TypeError) as error:
        sys.exit(f'Campaign check failed: {error}')
