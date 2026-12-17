"""Observed hops must be neighbours on the received path."""
import unittest
from types import SimpleNamespace
from unittest import mock

import link_model
from worker_context import WorkerContext


class ObservedHopTests(unittest.TestCase):
    def setUp(self):
        self.ids = [c * 64 for c in "abcde"]
        self.nodes = {k: {"lat": 54 + i/100, "lon": -1} for i, k in enumerate(self.ids)}
        self.topology = mock.Mock(snapshot=SimpleNamespace(physical_pairs=set()))
        self.topology.get.return_value = self.nodes, set()
        self.context = WorkerContext()

    def edges(self, path, **overrides):
        job = {"rx_node_id": self.ids[-1], "src_node_id": self.ids[0],
               "path_hash_size_bytes": 2, "path_hashes": path, **overrides}
        with mock.patch.object(link_model, "upsert_link_pair",
                               return_value=(9, None, 94, True, 4, 5, 8)) as write:
            link_model.process_observation_link_job(None, job, self.topology, context=self.context)
        return [(args[1][0], args[2][0], args[5]) for args, _ in write.call_args_list]

    def test_unresolved_gap_preserves_only_adjacent_pairs(self):
        self.assertEqual(self.edges(["bbbb", "ffff", "dddd"]),
                         [("a", "b", 1), ("d", "e", 1)])
        self.assertEqual(self.edges(["ffff"]), [])
        self.assertEqual(self.edges(["ffff", "bbbb", "cccc", "ffff"]), [("b", "c", 1)])

    def test_malformed_paths_cannot_seed_a_link(self):
        for path in (["aa"], ["zzzz"], ["bbbb", "cccccc"], ["aaaa"] * 33):
            self.assertEqual(self.edges(path), [])
        self.assertEqual(self.edges(["bbbb"], hop_count=2), [])
        self.assertEqual(self.edges(["bbbbbbbb"], path_hash_size_bytes=4), [])
        self.topology.get.assert_not_called()

    def test_previous_choice_does_not_make_an_ambiguous_prefix_unique(self):
        self.nodes["eeee" + "0" * 60] = {"lat": 54.2, "lon": -1}
        self.assertEqual(self.edges(["eeee"]), [])
        self.assertEqual(self.edges(["bbbb", "cccc", "bbbb"]),
                         [("b", "c", 1), ("b", "e", 1)])

    def test_each_three_byte_hop_stays_in_order(self):
        self.assertEqual(self.edges(["BBBBBB", "cccccc"], path_hash_size_bytes=3),
                         [("a", "b", 1), ("b", "c", 1), ("c", "e", 1)])
