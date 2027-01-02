import json
import unittest

from capacity import forecast


class CapacityTest(unittest.TestCase):
    def setUp(self):
        self.audit = {
            'recordedAt': '2027-01-02T00:00:00Z',
            'hypertables': [{'target': 'packet_store.packets'}],
            'operational': [
                {'target': 'mesh.ingest_observation_' + table, 'estimated_rows': '100', 'total_bytes': size}
                for table, size in [('ledger', '20000'), ('tombstones', '8000')]],
        }
        self.pair = [{
            'packetTable': table, 'packetBytes': size, 'walBytes': 100000,
            'counts': {'receptions': 100, 'uids': 10, 'guards': 100, 'ledger': 100, 'digest': 'a' * 64},
        } for table, size in [('packet_store.packets', 80000), ('mesh.packets', 300000)]]

    def result(self, daily=1000000):
        log = '# STORAGE_MEASUREMENTS ' + json.dumps(self.pair) + '\n'
        return forecast(self.audit, log, daily, [1, 10])['scenarios']

    def test_decimal_storage_and_service_rate(self):
        base, ten = self.result()
        self.assertEqual(base['legacyHotPacketGB14Days'], 42)
        self.assertEqual(base['compactHotPacketGB3Days'], 2.4)
        self.assertEqual(ten['hotLedgerGB60Days'], 120)
        self.assertEqual(ten['guardGrowthGB365Days'], 292)
        self.assertEqual(ten['compactWalGeneratedGBPerDay'], 10)
        self.assertEqual(ten['ledgerMovesNeededPerMinute'], 6945)
        self.assertTrue(base['belowLedgerSchedulingCeiling'])
        self.assertFalse(ten['belowLedgerSchedulingCeiling'])
        self.assertFalse(self.result(720000)[1]['belowLedgerSchedulingCeiling'])

    def test_rejects_mismatched_or_incomplete_inputs(self):
        with self.assertRaises(ValueError):
            self.result(0)
        self.pair[0]['counts']['digest'] = 'b' * 64
        with self.assertRaises(ValueError):
            self.result()
        self.pair[1]['counts']['digest'] = 'b' * 64
        self.audit['operational'][0]['estimated_rows'] = '-1'
        with self.assertRaises(ValueError):
            self.result()


if __name__ == '__main__':
    unittest.main()
