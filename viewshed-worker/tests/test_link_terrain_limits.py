import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import link_model
from rf.terrain import InvalidTerrainRequest, RetryableTerrainError
from worker_context import WorkerContext


class LinkTerrainLimitTests(unittest.TestCase):
    def setUp(self):
        self.context = WorkerContext()
        self.near_id = 'a' * 64
        self.far_id = 'b' * 64
        self.near = {'lat': 51.05, 'lon': -1.02, 'elevation_m': 10.0}
        self.far = {'lat': 60.0, 'lon': -8.0, 'elevation_m': 5.0}
        self.nodes = {self.near_id: self.near, self.far_id: self.far}
        self.topology = mock.Mock(scope='public', snapshot=SimpleNamespace(physical_pairs=set()))
        self.topology.get.return_value = (self.nodes, set())
        self.error = InvalidTerrainRequest('terrain request exceeds the tile count limit')

    def test_oversize_candidate_does_not_abort_other_planned_links(self):
        def acquire_tiles(_directory, _lat, _lon, peer_lat, _peer_lon, _log):
            if peer_lat == self.far['lat']:
                raise self.error
            return [Path('/fixture/terrain.hgt')]

        with (
            mock.patch.object(self.context.topology, 'get', self.topology.get),
            mock.patch.object(link_model, 'get_support_tree', return_value=None),
            mock.patch.object(link_model, 'physical_candidate_radius_km', return_value=2000),
            mock.patch.object(link_model, 'ensure_tiles_for_link', side_effect=acquire_tiles) as acquire,
            mock.patch.object(link_model, 'build_vrt'),
            mock.patch.object(link_model, 'compute_path_loss',
                              return_value=SimpleNamespace(viable=True, path_loss_db=104.2)),
            self.assertLogs('worker', level='WARNING'),
        ):
            links = link_model.compute_planned_links(None, 51.0, -1.0, 12, None, context=self.context)
        self.assertEqual(acquire.call_count, 2)
        self.assertEqual([link['peer_id'] for link in links], [self.near_id])

    def test_oversize_hop_keeps_observed_counts_and_processes_next_hop(self):
        relay_id = 'c' * 64
        self.nodes[relay_id] = {'lat': 51.1, 'lon': -1.0}
        job = {'rx_node_id': self.near_id, 'src_node_id': self.far_id,
               'path_hashes': ['cccc'], 'path_hash_size_bytes': 2}

        with (
            mock.patch.object(link_model, 'upsert_link_pair', return_value=(7, None, None, None, 2, 5, 1)),
            mock.patch.object(link_model, 'ensure_physical_link_metrics',
                              side_effect=[self.error, (8, 104.2, True, 3, 5, 2)]) as measure,
            self.assertLogs('worker', level='WARNING'),
        ):
            updates = link_model.process_observation_link_job(None, job, self.topology, context=self.context)
        self.assertEqual(measure.call_count, 2)
        self.assertEqual(updates[0].observed_count, 7)
        self.assertEqual(updates[0].count_b_to_a, 5)
        self.assertIsNone(updates[0].itm_viable)
        self.assertEqual(updates[1].itm_path_loss_db, 104.2)

    def test_physical_link_ignores_only_nonretryable_terrain_limit(self):
        job = {'node_a_id': self.near_id, 'node_b_id': self.far_id}
        with (
            mock.patch.object(link_model, 'ensure_physical_link_metrics', side_effect=self.error),
            self.assertLogs('worker', level='WARNING'),
        ):
            self.assertEqual(
                link_model.process_physical_link_job(None, job, self.topology, context=self.context), []
            )
        self.topology.include_pair.assert_not_called()

        with mock.patch.object(link_model, 'ensure_physical_link_metrics',
                               side_effect=RetryableTerrainError('temporary fixture error')):
            with self.assertRaises(RetryableTerrainError):
                link_model.process_physical_link_job(None, job, self.topology, context=self.context)


if __name__ == '__main__':
    unittest.main()
