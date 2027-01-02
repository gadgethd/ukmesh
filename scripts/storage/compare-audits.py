#!/usr/bin/env python3
"""Check same-snapshot storage audits and emit a shareable aggregate report."""

import argparse
import json
import math
import re
from pathlib import Path
from statistics import median

REQUIRED = {
    'api_recent_packets', 'ml_networks', 'ml_training', 'privacy_endpoint',
    'historical_paths', 'path_trend_raw', 'path_trend_daily',
}
DICTIONARIES = ('packet_store.bodies', 'packet_store.nodes', 'packet_store.topics')
OTHER = ('mesh.packet_paths', 'core.node_status_samples', 'core.node_neighbor_samples')


def summarise(audit, reference):
    work = audit['workloads']
    if (work['start'], work['end']) != reference['window']:
        raise ValueError('probe windows differ')
    tables = {row['target']: row for row in audit['hypertables']}
    ops = {row['target']: row for row in audit['operational']}
    physical, = {'packet_store.packets', 'mesh.packets'}.intersection(tables)
    compact = physical == 'packet_store.packets'
    dictionary_bytes = sum(int(ops[name]['total_bytes']) for name in DICTIONARIES) if compact else 0
    # Migration 182 added the exceptional-spelling directory and its expiry
    # index. Older frozen four-stage runs predate the table.
    migration = re.match(r'^(\d+)_', str(audit['database'].get('migration', '')))
    alias = 'packet_store.hash_aliases'
    if compact and (alias in ops or (migration and int(migration[1]) >= 182)):
        dictionary_bytes += int(ops[alias]['total_bytes'])
    expected = REQUIRED | ({'privacy_worker'} if compact else set())
    probes = {probe['name']: probe for probe in work['probes']}
    if set(probes) != expected or len(probes) != len(work['probes']):
        raise ValueError('missing, repeated or unexpected workload')
    times = {}
    for key, probe in probes.items():
        measurements = probe['elapsedMs']
        if len(measurements) != 3 or not all(math.isfinite(t) and t >= 0 for t in measurements):
            raise ValueError(f'incomplete timings for {key}')
        if not re.fullmatch('[a-f0-9]{64}', probe['sha256']) or probe['count'] < 1:
            raise ValueError(f'empty result or missing digest for {key}')
        match = {'privacy_worker': 'privacy_endpoint', 'path_trend_daily': 'path_trend_raw'}.get(key, key)
        evidence = {name: probe[name] for name in ('count', 'sha256')}
        if reference['results'].setdefault(match, evidence) != evidence:
            raise ValueError(f'{key} returned different data')
        times[key] = {'ms': measurements, 'medianMs': median(measurements)}
    return {
        'recordedAt': audit['recordedAt'],
        'databaseBytes': int(audit['database']['bytes']),
        'packetTable': physical,
        'dictionaryBytes': dictionary_bytes,
        'packetBytesIncludingDictionaries': int(tables[physical]['total_bytes']) + dictionary_bytes,
        'hypertables': {
            name: {k: int(tables[name][k]) for k in (
                'chunks', 'compressed', 'total_bytes', 'index_bytes', 'residual_index_bytes'
            )} for name in (physical, *OTHER)
        },
        'coveredDays': work['savedDays'],
        'timings': times,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for stage in ('legacy', 'compressed', 'split', 'final'):
        parser.add_argument(stage, type=Path)
    files = vars(parser.parse_args())
    reference = {}
    stages = {}
    for stage, path in files.items():
        audit = json.loads(path.read_text(encoding='utf8'))
        if not reference:
            reference = {
                'window': (audit['workloads']['start'], audit['workloads']['end']),
                'results': {},
                'engine': {k: audit['database'][k] for k in ('postgres', 'timescale')},
            }
        if any(audit['database'][k] != v for k, v in reference['engine'].items()):
            raise ValueError('engine versions differ')
        report = summarise(audit, reference)
        if (report['packetTable'] == 'mesh.packets') != (stage in ('legacy', 'compressed')):
            raise ValueError(f'unexpected packet layout for {stage}')
        stages[stage] = report
    print(json.dumps({**reference, 'stages': stages}, indent=2))


if __name__ == '__main__':
    main()
