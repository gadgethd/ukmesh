#!/usr/bin/env python3
"""Project packet, hot ledger and replay guard storage from the Dev measurements."""

import argparse
import json
import math
from pathlib import Path
import re


def positive(value):
    # PostgreSQL bigint results in storageAudit are decimal strings.
    if not re.fullmatch('[1-9][0-9]*', str(value)):
        raise ValueError('expected a positive integer measurement')
    return int(value)


def forecast(audit, log, daily, multiples):
    """One ledger entry and permanent guard per reception, with unchanged row widths."""
    daily = positive(daily)
    if not any(row['target'] == 'packet_store.packets' for row in audit['hypertables']):
        raise ValueError('supply an audit of the switched compact database')
    lines = re.findall(r'^(?:# )?STORAGE_MEASUREMENTS (.+)$', log, re.MULTILINE)
    if len(lines) != 1:
        raise ValueError('expected one paired STORAGE_MEASUREMENTS line')
    pair = json.loads(lines[0])
    layouts = {run['packetTable']: run for run in pair}
    if len(pair) != 2 or set(layouts) != {'mesh.packets', 'packet_store.packets'}:
        raise ValueError('expected one original run and one compact run')
    original, compact = layouts['mesh.packets'], layouts['packet_store.packets']
    counts = compact['counts']
    n = positive(counts['receptions'])
    if (counts != original['counts'] or not re.fullmatch('[0-9a-f]{64}', counts['digest'])
            or counts['guards'] != n or counts['ledger'] != n):
        raise ValueError('the measured runs must match and have complete receipt coverage')

    def row_bytes(target):
        row, = [r for r in audit['operational'] if r['target'] == target]
        return positive(row['total_bytes']) / positive(row['estimated_rows'])

    ledger = row_bytes('mesh.ingest_observation_ledger')
    guard = row_bytes('mesh.ingest_observation_tombstones')
    legacy = positive(original['packetBytes']) / n
    packets = positive(compact['packetBytes']) / n
    wal = positive(compact['walBytes']) / n
    scenarios = []
    for factor in multiples:
        arrivals = daily * positive(factor)
        scenarios.append({
            'multiple': factor, 'receptionsPerDay': arrivals,
            'receptionsPerSecond': round(arrivals / 86400, 3),
            'legacyHotPacketGB14Days': round(legacy * arrivals * 14 / 1e9, 2),
            'legacyHotPacketGB3Days': round(legacy * arrivals * 3 / 1e9, 2),
            'compactHotPacketGB3Days': round(packets * arrivals * 3 / 1e9, 2),
            'hotLedgerGB60Days': round(ledger * arrivals * 60 / 1e9, 2),
            'guardGrowthGB365Days': round(guard * arrivals * 365 / 1e9, 2),
            'compactWalGeneratedGBPerDay': round(wal * arrivals / 1e9, 2),
            'ledgerMovesNeededPerMinute': math.ceil(arrivals / 1440),
            'belowLedgerSchedulingCeiling': arrivals < 5000 * 1440,
        })
    return {
        'auditAt': audit['recordedAt'],
        'benchmarkReceptions': n,
        'benchmarkReceptionsPerUid': round(n / positive(counts['uids']), 2),
        'averageBytes': {key: round(value, 2) for key, value in (
            ('legacyPacket', legacy), ('compactPacket', packets), ('ledger', ledger), ('guard', guard))},
        'ledgerSchedulingCeilingPerMinute': 5000,
        'scenarios': scenarios,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('audit', type=Path, help='storageAudit JSON after cutover')
    parser.add_argument('benchmark', type=Path, help='output of npm run benchmark:storage')
    parser.add_argument('--daily', type=int, required=True, help='baseline receptions per 24 hours')
    parser.add_argument('--multiples', type=int, nargs='+', default=[1, 2, 5, 10])
    args = parser.parse_args()
    try:
        result = forecast(json.loads(args.audit.read_text(encoding='utf8')),
                          args.benchmark.read_text(encoding='utf8'), args.daily, args.multiples)
    except (OSError, KeyError, TypeError, ValueError) as exc:
        parser.error(f'invalid storage measurement: {exc}')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
