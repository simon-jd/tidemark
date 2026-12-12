"""Reconcile published summaries with individual records, without starting any processes.

This checks coverage, consistency and reported outcomes. To re-execute the
linearizability model and disk faults, use the corresponding replay commands.
"""
import argparse
from collections import Counter
import gzip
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
    events = row['faults']
    require(len(events) == (duration - 30000)//9000, 'missing fault window')
    expected = Counter({k: 2 for k in FAULTS}) if mixed else Counter({mode: 10})
    require(Counter(e['kind'] for e in events) == expected, 'incomplete fault coverage')
    end = 15000
    for e in events:
        kind = e['kind']
        require(end <= e['start_ms'] <= e['end_ms'] <= duration - 15000, 'quiet period or overlap')
        end = e['end_ms']
        if kind == 'powerloss' and dirty:
            require(e.get('truncated_bytes', 0) >= e.get('pending_wal_bytes', 0) > 0, 'dirty WAL check')
        if kind == 'rolling':
            require(sorted(e['targets']) == [1, 2, 3, 4, 5], 'incomplete rolling restart')
        if kind == 'reply-loss':
            require(e['dropped_replies'] > 0, 'no dropped frames')


def chaos(path, smoke_only=False):
    def group(label, seeds, suffix='', dirty=True):
        totals = Counter()
        for seed in seeds:
            data = json.loads((path / f'seed-{seed:05d}{suffix}.json').read_text())
            try:
                verify_trial(data, seed, dirty)
            except (KeyError, ValueError) as e:
                raise ValueError(f'{seed}{suffix}: {e}') from e
            for key in ('completed', 'acked_writes', 'histories', 'unknown', 'timeouts', 'rpc_transport_retries'):
                totals[key] += data[key]
            for event in data['faults']:
                totals.update(faults=1, truncated_bytes=event.get('truncated_bytes', 0),
                              dropped_replies=event.get('dropped_replies', 0))
        print(f'{label}: {len(seeds)} passes, {dict(totals)}')

    group('controls', range(7001, 7009), dirty=False)
    if not smoke_only:
        group('dirty control', [7006], '-wal')
        group('mixed', range(10001, 10031))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('subset', nargs='?', choices=('sim', 'smoke', 'chaos', 'all'), default='all')
    args = parser.parse_args()
    try:
        if args.subset in ('sim', 'all'):
            simulation(ROOT / 'sim')
        if args.subset != 'sim':
            chaos(ROOT / 'chaos/raw', args.subset == 'smoke')
    except (OSError, ValueError, KeyError, TypeError) as error:
        sys.exit(f'Campaign check failed: {error}')
