#!/usr/bin/env python3
"""Read-only smoke checks for the running main Dev API with active replay.

Print only aggregate counts and durations. Never write packet identifiers,
payloads, response bodies or a URL containing a packet hash to the log.
"""

import http.client
import json
import re
import time


def check(condition, message):
    if not condition:
        raise ValueError(message)


def main():
    report = {}

    def get(name, path):
        conn = http.client.HTTPConnection('127.0.0.1', 3100, timeout=40)
        start = time.monotonic()
        try:
            conn.request('GET', path)
            response = conn.getresponse()
            check(response.status == 200, f'{name} returned HTTP {response.status}')
            data = json.load(response)
        finally:
            conn.close()
        report[name] = {'ms': round(1000 * (time.monotonic() - start), 1)}
        return data

    check(get('readiness', '/api-readyz').get('status') == 'ready', 'backend unready')
    stats = get('stats', '/api/stats?network=ukmesh')
    check(stats['totalNodes'] > 0 and stats['packetsDay'] > 0, 'no retained daily traffic')
    report['stats'].update(nodes=stats['totalNodes'], packetsDay=stats['packetsDay'])
    feed = '/api/packets/recent?network=ukmesh&limit=10'
    for name, suffix in [('slim', '&fields=slim'), ('raw', '&raw=1'), ('recent', '')]:
        items = get(name, feed + suffix)
        check(isinstance(items, list) and 0 < len(items) <= 10, f'{name} needs active replay')
        check(all('time' in item and 'packet_hash' in item for item in items), f'{name} shape changed')
        report[name]['rows'] = len(items)
    packet = next((row['packet_hash'] for row in items
                   if re.fullmatch(r'[a-fA-F0-9]{1,128}', row.get('packet_hash') or '')), None)
    check(packet, 'no addressable recent packet')
    detail = get('detail', f'/api/packets/{packet}?network=ukmesh')
    check(detail['packetHash'] == packet and 'payload' in detail and 'rawHex' in detail,
          'detail identity or content fields differ')
    check(isinstance(detail['observations'], list) and detail['observations'], 'empty detail')
    report['detail']['observations'] = len(detail['observations'])
    trend = get('charts', '/api/stats/charts?network=ukmesh&sections=paths')['pathDecodeTrend']
    check(isinstance(trend, list) and trend, 'missing chart days')
    report['charts']['days'] = len(trend)
    paths = get('paths', '/api/path-beta/multibyte-paths?network=ukmesh')
    check(paths['ok'] and isinstance(paths['segments'], list), 'invalid path segments')
    report['paths']['segments'] = len(paths['segments'])
    spam = get('spam', '/api/spam/messages/status?network=ukmesh')
    check('activeIncidents' in spam and 'updatedAt' in spam, 'missing Spam Watch state')
    print(json.dumps(report, separators=(',', ':')))


if __name__ == '__main__':
    main()
