import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from relay_archive import adjacent, aggregate, flood, prefix_index


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        self.row = dict(packet_hash='packet', route_type='0', path_hash_size_bytes='3',
                        hop_count='2', path='123456>ABCDEF')
        self.raw = '141234000082123456ABCDEF0123'

    def test_wire_header_must_match_the_log(self):
        self.assertEqual(flood(self.row, self.raw),
                         (3, ['123456', 'ABCDEF'], (5, '0123', 0x3412)))
        self.assertEqual(flood(dict(self.row, route_type='1'), '1582123456ABCDEF0123'),
                         (3, ['123456', 'ABCDEF'], None))
        for raw in [self.raw[:-4], self.raw[:-1], 'zz', '14', self.raw.replace('82', 'c2')]:
            self.assertIsNone(flood(self.row, raw))
        for key, value in [('path_hash_size_bytes', '2'), ('hop_count', '1'),
                           ('path', '123456>ABCDFE'), ('packet_hash', '')]:
            self.assertIsNone(flood({**self.row, key: value}, self.raw))

    def test_direct_routing_is_never_relay_evidence(self):
        self.assertIsNone(flood(dict(self.row, route_type='3'), '17' + self.raw[2:]))
        self.assertIsNone(flood(dict(self.row, route_type='2'), '1682123456ABCDEF0123'))

    def test_ambiguous_prefix_is_a_gap_even_for_hidden_keys(self):
        _, lookup = prefix_index(['AA001100', 'AA001101', 'BB001100', 'CC001100'])
        self.assertNotIn('AA0011', lookup)
        self.assertEqual(list(adjacent([lookup.get(p) for p in ('BB0011', 'AA0011', 'CC0011')])), [])
        self.assertEqual(list(adjacent(['A', 'A', None, 'B', 'C'])), [('B', 'C')])

    def test_pair_totals_deduplicate_receivers_and_exclude_conflicting_directions(self):
        nodes = []
        for index, prefix in enumerate(['123456', 'ABCDEF', 'BB0011']):
            key = prefix.ljust(64, '0')
            nodes.append(dict(node_id=key, public_key=key, name=f'Relay {index}', role='2',
                              lat=str(51 + index), lon='-1', network='ukmesh', last_mqtt_observer_seen_at=''))
        packets = []

        def hear(packet_hash, path):
            packets.append(dict(self.row, packet_hash=packet_hash, route_type='1', path=path,
                                time=str(len(packets)), network='ukmesh', rx_node_id=f'RX{len(packets)}',
                                src_node_id='', raw_hex='1582' + path.replace('>', '') + packet_hash))

        for packet in ('01', '01', '02', '03'):
            hear(packet, '123456>ABCDEF')
        for packet in ('03', '04'):
            hear(packet, 'ABCDEF>123456')
        # Four receptions of only three distinct packets cannot create a pair.
        for packet in ('05', '06', '07', '07'):
            hear(packet, '123456>BB0011')

        inputs = dict(nodes=nodes, packets=packets, raw_packets=packets)
        with TemporaryDirectory() as directory, \
                patch('relay_archive.rows', side_effect=lambda _, name: inputs[name]), \
                patch('relay_archive.region_model', return_value=[]), patch('builtins.print'):
            aggregate(None, Path(directory))
            graph = json.loads((Path(directory) / 'repeater-paths.json').read_text())
        # Hash 03 contributes once to the total and to neither direction.
        self.assertEqual(graph['edges'], [[0, 1, 4, 2, 1]])
        self.assertEqual([n['name'] for n in graph['nodes']], ['Relay 0', 'Relay 1'])


if __name__ == '__main__':
    unittest.main()
