"""Exercise the aggregate checker without copying any database content."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


def audit(compact):
    probes = ['api_recent_packets', 'ml_networks', 'ml_training', 'privacy_endpoint',
              'historical_paths', 'path_trend_raw', 'path_trend_daily']
    if compact:
        probes.append('privacy_worker')
    physical = 'packet_store.packets' if compact else 'mesh.packets'
    return {
        'recordedAt': 'now',
        'database': {'postgres': '16', 'timescale': '2', 'bytes': '500'},
        'workloads': {'start': 'from', 'end': 'until', 'savedDays': 3,
                      'probes': [{'name': p, 'count': 1, 'sha256': 'f' * 64, 'elapsedMs': [6, 4, 5]}
                                 for p in probes]},
        'hypertables': [{'target': table, 'total_bytes': '100', 'index_bytes': '10', 'chunks': 1,
                         'compressed': 0, 'residual_index_bytes': '0'}
                        for table in [physical, 'mesh.packet_paths', 'core.node_status_samples',
                                      'core.node_neighbor_samples']],
        'operational': [{'target': 'packet_store.' + table, 'total_bytes': '12'}
                        for table in ['bodies', 'nodes', 'topics']],
        'private': 'sensitive data must never be forwarded',
    }


class CompareTests(unittest.TestCase):
    def compare(self, report):
        with tempfile.TemporaryDirectory() as directory:
            files = []
            for i, data in enumerate([audit(False), audit(False), audit(True), report]):
                path = Path(directory) / f'{i}.json'
                path.write_text(json.dumps(data))
                files.append(path)
            return subprocess.run([sys.executable, Path(__file__).with_name('compare-audits.py'), *files],
                                  capture_output=True, text=True)

    def test_summary_adds_shared_tables_once(self):
        result = self.compare(audit(True))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('sensitive data', result.stdout)
        stages = json.loads(result.stdout)['stages']
        self.assertEqual(stages['legacy']['packetBytesIncludingDictionaries'], 100)
        self.assertEqual(stages['final']['packetBytesIncludingDictionaries'], 136)
        self.assertEqual(stages['split']['timings']['privacy_worker']['medianMs'], 5)

    def test_alias_directory_counts_after_migration(self):
        source = audit(True)
        source['database']['migration'] = '182_sparse_hash_lookups.sql'
        self.assertNotEqual(self.compare(source).returncode, 0)
        source['operational'].append({'target': 'packet_store.hash_aliases', 'total_bytes': '7'})
        result = self.compare(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        final = json.loads(result.stdout)['stages']['final']
        self.assertEqual(final['dictionaryBytes'], 43)
        self.assertEqual(final['packetBytesIncludingDictionaries'], 143)

    def test_fail_closed(self):
        source = audit(True)
        errors = [
            (['workloads', 'end'], 'different'),
            (['workloads', 'probes', 0, 'count'], 0),
            (['workloads', 'probes', -1, 'sha256'], '0' * 64),
            (['workloads', 'probes', -2, 'sha256'], '1' * 64),
            (['workloads', 'probes', 1, 'elapsedMs'], [5, 6]),
            (['workloads', 'probes', 2, 'name'], 'privacy_worker'),
            (['database', 'postgres'], '17'),
            (['hypertables', 0, 'target'], 'mesh.packets'),
        ]
        for keys, value in errors:
            with self.subTest(path=keys):
                changed = copy.deepcopy(source)
                parent = changed
                for key in keys[:-1]:
                    parent = parent[key]
                parent[keys[-1]] = value
                result = self.compare(changed)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, '')


if __name__ == '__main__':
    unittest.main()
