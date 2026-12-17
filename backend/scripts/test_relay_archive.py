import unittest
from relay_archive import adjacent, flood, prefix_index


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


if __name__ == '__main__':
    unittest.main()
