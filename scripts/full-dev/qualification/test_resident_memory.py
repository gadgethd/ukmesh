import json
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import resident_memory


class ResidentMemoryTests(TestCase):
    def test_reconciles_kernel_drift_once_and_leaves_other_projects_alone(self):
        managed = {'Id': 'managed-id', 'Name': '/ukmesh-full-alertmanager-1',
                   'Config': {'Labels': {'com.docker.compose.project': 'ukmesh-full'}},
                   'State': {'Running': True, 'Pid': 7, 'StartedAt': 'original'},
                   'HostConfig': {'Memory': 64, 'MemorySwap': 64}}
        foreign = {**managed, 'Id': 'foreign-id', 'Name': '/unmanaged'}
        expected = {'memory_limit_bytes': 64, 'memory_swap_limit_bytes': 64,
                    'effective_memory_max': 64, 'effective_swap_max': 0,
                    'swap_current_bytes': 0, 'swap_events': {'max': 0}}
        drifted = {**expected, 'effective_swap_max': 'max'}
        group = Path('/test/cgroup')

        def docker(args):
            if args[0] == 'ps':
                return SimpleNamespace(stdout=b'managed-id\nforeign-id\n' if args[-1].endswith('ukmesh-full') else b'')
            if args[0] == 'inspect':
                payload = [managed, foreign] if args[-1] == 'foreign-id' else [managed]
                return SimpleNamespace(stdout=json.dumps(payload).encode())
            return SimpleNamespace(stdout=b'')

        with patch.object(resident_memory, 'docker', side_effect=docker) as command, \
                patch.object(resident_memory, 'container_cgroup', return_value=group), \
                patch.object(resident_memory, 'memory_limit_evidence', side_effect=[drifted, expected, expected]):
            self.assertEqual(resident_memory.reconcile_containers(), 1)
            self.assertEqual(resident_memory.reconcile_containers(), 0)
        updates = [args[0] for args, _ in command.call_args_list if args[0][0] == 'update']
        self.assertEqual(updates, [['update', '--memory', '64', '--memory-swap', '64', 'managed-id']])
