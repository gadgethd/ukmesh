import logging
import unittest
from pathlib import Path
from unittest import mock

import worker
from rf.terrain import InvalidTerrainRequest


class FakeCursor:
    def __init__(self, db):
        self.db = db
        self._row = None

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, query, params=()):
        self.db.statements.append((query, params))
        if 'RETURNING observed_count' in query:
            self._row = (7, None, None, None, 0, 0, 1)
        else:
            self._row = None

    def fetchone(self):
        return self._row


class FakeDb:
    def __init__(self):
        self.statements = []

    def cursor(self):
        return FakeCursor(self)


class FakeRedis:
    def publish(self, *_args):
        raise AssertionError('publish_link_update should be patched out')


class PathLossResult:
    viable = True
    path_loss_db = 104.2
    profile = []


def terrain_limit_error() -> InvalidTerrainRequest:
    return InvalidTerrainRequest('terrain request requires 80 tiles (limit 64)')


class PlannedLinkTerrainLimitTests(unittest.TestCase):
    def setUp(self):
        self.near_peer = {
            'name': 'near',
            'lat': 51.05,
            'lon': -1.02,
            'elevation_m': 10.0,
        }
        self.far_peer = {
            'name': 'far',
            'lat': 60.0,
            'lon': -8.0,
            'elevation_m': 5.0,
        }
        self.nodes = {'a' * 64: self.near_peer, 'b' * 64: self.far_peer}

    def test_over_limit_candidate_does_not_abort_the_other_planned_links(self):
        def ensure_tiles(_srtm_dir, lat1, lon1, lat2, lon2, _log):
            if (lat2, lon2) == (self.far_peer['lat'], self.far_peer['lon']):
                raise terrain_limit_error()
            return [Path('/data/srtm/N51W002.hgt')]

        with mock.patch.object(
            worker, 'get_link_topology', return_value=(self.nodes, set())
        ), mock.patch.dict(
            worker.SUPPORT_CONTEXT, {'tree': None, 'node_ids': []}
        ), mock.patch.object(
            worker, 'physical_candidate_radius_km', return_value=2000.0
        ), mock.patch.object(
            worker, 'ensure_tiles_for_link', side_effect=ensure_tiles
        ) as acquire, mock.patch.object(
            worker, 'build_vrt'
        ), mock.patch.object(
            worker, 'compute_path_loss', return_value=PathLossResult()
        ), self.assertLogs('worker', level='WARNING') as logs:
            links = worker.compute_planned_links(None, 51.0, -1.0, 12.0, None)

        self.assertEqual([link['peer_id'] for link in links], ['a' * 64])
        self.assertEqual(acquire.call_count, 2)
        self.assertTrue(any('exceeds terrain limits' in line for line in logs.output))


class ObservationLinkTerrainLimitTests(unittest.TestCase):
    def test_over_limit_hop_does_not_fail_the_observation_job(self):
        src_id = 'a' * 64
        rx_id = 'b' * 64
        nodes = {
            src_id: {'name': 'src', 'lat': 51.0, 'lon': -1.0, 'elevation_m': 10.0},
            rx_id: {'name': 'rx', 'lat': 58.0, 'lon': -6.0, 'elevation_m': 20.0},
        }
        job = {
            'rx_node_id': rx_id,
            'src_node_id': src_id,
            'path_hashes': ['ff'],
            'path_hash_size_bytes': 2,
        }
        db = FakeDb()

        with mock.patch.object(
            worker, 'get_link_topology', return_value=(nodes, set())
        ), mock.patch.object(
            worker, 'ensure_physical_link_metrics', side_effect=terrain_limit_error()
        ), mock.patch.object(
            worker, 'publish_link_update'
        ) as publish, self.assertLogs('worker', level='WARNING') as logs:
            worker.process_observation_link_job(db, FakeRedis(), job)

        publish.assert_called_once()
        args = publish.call_args.args
        self.assertEqual(args[1:4], (src_id, rx_id, 7))
        self.assertIsNone(args[4])
        self.assertIsNone(args[5])
        self.assertTrue(any('skipped ITM metrics' in line for line in logs.output))


if __name__ == '__main__':
    unittest.main()
