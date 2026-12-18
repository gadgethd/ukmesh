"""Build coarse public DEV map data from an offline UK Mesh daily export.

Run from backend after npm ci. The paired reception files must be in identical
order. Nothing in the output identifies a receiver, a packet or a radio key.
"""
import argparse
from collections import Counter, defaultdict
import csv
import gzip
import json
from pathlib import Path
import re
import subprocess

BASE = Path(__file__).resolve().parents[1]
NETWORKS = {'ukmesh', 'northeast', 'teesside'}
EXCLUDED = re.compile(r'observer|replay|archive|estimate|private|mqtt|hidden|(?:^|[\W_])obs(?:[\W_]|$)', re.I)


def rows(root, name):
    with gzip.open(root / (name + '.csv.gz'), 'rt', encoding='utf-8', newline='') as stream:
        yield from csv.DictReader(stream)


def region_model(operation, data):
    result = subprocess.run(['node', '--import', 'tsx', 'scripts/region-evidence.ts', operation],
                            cwd=BASE, input=json.dumps(data), capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError('Check backend dependencies and region model for ' + operation)
    return json.loads(result.stdout)


def flood(row, raw):
    """Match the wire path to the log before treating hops as observations."""
    if row['route_type'] not in ('0', '1') or not row['packet_hash']:
        return None
    if not re.fullmatch(r'(?:[0-9A-Fa-f]{2})+', raw):
        return None
    wire = bytes.fromhex(raw)
    route = wire[0] & 3
    if str(route) != row['route_type'] or wire[0] >> 6:
        return None
    offset = 5 if route == 0 else 1
    if len(wire) <= offset:
        return None
    size, hops = (wire[offset] >> 6) + 1, wire[offset] & 63
    end = offset + 1 + size * hops
    if size > 3 or size * hops > 64 or end >= len(wire):
        return None
    path = [wire[i:i+size].hex().upper() for i in range(offset + 1, end, size)]
    if (row['path_hash_size_bytes'] != str(size) or row['hop_count'] != str(hops)
            or row['path'].upper() != '>'.join(path)):
        return None
    scope = None if route else ((wire[0] >> 2) & 15, wire[end:].hex(), int.from_bytes(wire[1:3], 'little'))
    return size, path, scope


def prefix_index(nodes):
    # Include every role, even a hidden station, when testing ambiguity.
    entries = defaultdict(set)
    for key in nodes:
        for width in (2, 4, 6):
            entries[key[:width]].add(key)
    return entries, {p: next(iter(keys)) for p, keys in entries.items() if len(keys) == 1}


def adjacent(path):
    # Keep unresolved hops in place so A, ?, C can never assert A-C.
    for a, b in zip(path, path[1:]):
        if a and b and a != b:
            yield a, b


def aggregate(root, destination):
    nodes = {row['node_id'].upper(): row for row in rows(root, 'nodes')
             if row['network'] in NETWORKS and re.fullmatch('[0-9a-fA-F]{64}', row['node_id'])}
    private = {k for k, n in nodes.items() if '🚫' in n['name']}
    excluded = {k for k, n in nodes.items() if n['last_mqtt_observer_seen_at'] or EXCLUDED.search(n['name'])}
    prefixes, unique = prefix_index(nodes)
    scoped, unscoped = defaultdict(set), defaultdict(set)
    scope_by_packet, paths = defaultdict(set), defaultdict(set)
    links, blocked = defaultdict(set), set()
    flags = Counter()
    for r, w in zip(rows(root, 'packets'), rows(root, 'raw_packets'), strict=True):
        if any(r[k] != w[k] for k in ('time', 'packet_hash', 'rx_node_id')):
            raise ValueError('Reception and wire records are out of order')
        flags['receptions'] += 1
        key = r['packet_hash']
        rx = r['rx_node_id'].upper()
        excluded.add(rx)
        if (rx in private or r['src_node_id'].upper() in private
                or any(prefixes.get(p, set()) & private for p in r['path'].upper().split('>'))):
            blocked.add(key)
        if r['network'] not in NETWORKS:
            continue
        evidence = flood(r, w['raw_hex'])
        if evidence is None:
            flags['excluded_direct_or_invalid'] += 1
            continue
        width, raw_path, scope = evidence
        if scope is not None:
            scope_by_packet[key].add(scope)
        if width < 2:
            continue
        path = [unique.get(p) for p in raw_path]
        for station in set(filter(None, path)):
            (scoped if scope else unscoped)[station].add(key)
            if scope:
                paths[key].add(station)
        # Use only the widest MeshCore hop identifiers for graph edges.
        if width == 3:
            for pair in adjacent(path):
                links[pair].add(key)

    places = {}
    for k, r in nodes.items():
        if (k in private or k in excluded or r['role'] != '2' or not r['lat'] or not r['lon']
                or r['public_key'].upper() != k):
            continue
        lat, lon = float(r['lat']), float(r['lon'])
        # Match the website display envelope including Northern Ireland.
        if 49.5 <= lat <= 61.2 and -8.8 <= lon <= 2.2:
            places[k] = (round(lat*20)/20, round(lon*20)/20)

    cells = defaultdict(lambda: [set(), set()])
    for k, place in places.items():
        for dest, source in zip(cells[place], (scoped, unscoped)):
            dest.update(source[k] - blocked)
    areas = [[*loc, len(s), len(u)] for loc, (s, u) in sorted(cells.items()) if s or u]

    # The packet ID does not cover the transport codes. Conflicting copies
    # cannot be assigned to a particular region by choosing the latest one.
    public = {h: scopes for h, scopes in scope_by_packet.items() if h not in blocked}
    probes = {h: next(iter(s)) for h, s in public.items() if len(s) == 1}
    labels = region_model('labels', list(probes.values()))
    groups = defaultdict(set)
    for key, name in zip(probes, labels, strict=True):
        if name:
            groups[name].add(key)
    flags.update(scoped=len(public), conflicting=len(public)-len(probes),
                 labelled=sum(map(len, groups.values())))
    regions = []
    for name, hashes in sorted(groups.items(), key=lambda item: (-len(item[1]), item[0])):
        if len(hashes) < 4:
            continue
        counts = Counter(k for h in hashes for k in paths[h] if k in places)
        eligible = {k for k, n in counts.items() if n >= 3 and n*10 >= len(hashes)}
        members = defaultdict(set)
        for h in hashes:
            for k in paths[h] & eligible:
                members[places[k]].add(h)
        regions.append(dict(name=name, total=len(hashes),
                            cells=[[*loc, len(ids)] for loc, ids in sorted(members.items())]))
    snapshot = region_model('footprints', regions)
    flags['regions'] = len(snapshot)
    flags['mapped'] = sum(bool(row['footprint']) for row in snapshot)
    flags['areas'] = len(areas)
    flags['represented'] = sum(row['packetsTotal'] for row in snapshot)

    edges = []
    for a, b in {tuple(sorted(pair)) for pair in links}:
        if a not in places or b not in places or places[a] == places[b]:
            continue
        forward = links[a, b] - blocked
        reverse = links[b, a] - blocked
        # Repeated copies of one packet cannot corroborate both directions.
        total = len(forward | reverse)
        if total >= 4:
            edges.append((a, b, total, len(forward-reverse), len(reverse-forward)))
    keys = sorted({k for a, b, *_ in edges for k in (a, b)}, key=lambda k: (places[k], k))
    ids = {k: i for i, k in enumerate(keys)}

    def station(k):
        name = nodes[k]['name'].strip()
        if not name or re.search(r'[A-Fa-f0-9]{12,}|@|https?://', name):
            name = 'Relay ' + str(ids[k] + 1)
        return dict(lat=places[k][0], lon=places[k][1], name=name)

    graph = dict(nodes=[station(k) for k in keys],
                 edges=sorted([[ids[a], ids[b], n, f, r] for a, b, n, f, r in edges],
                              key=lambda e: (-e[2], e[0], e[1])))
    flags.update(links=len(edges), reciprocal=sum(min(f, r) >= 4 for a, b, n, f, r in edges))
    destination.mkdir(parents=True, exist_ok=True)
    for file, data in [('relay-areas', areas), ('region-snapshot', snapshot), ('repeater-paths', graph)]:
        (destination / (file + '.json')).write_text(json.dumps(data, separators=(',', ':')))
    print(json.dumps(flags, sort_keys=True))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    aggregate(args.input, args.output)
