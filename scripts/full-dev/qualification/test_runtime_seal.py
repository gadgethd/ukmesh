from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from common import write_json
from consumer_refs import describe_consumer
import runtime_seal


class RuntimeSeal(TestCase):
    def test_reports_only_changed_service_names_before_measuring(self):
        with TemporaryDirectory() as directory:
            run = Path(directory)
            snapshot = {'run_id': run.name, 'source': {}, 'profile_sha256': 'sealed',
                        'runtime': {'sample-broker': {'image_id': 'sealed'}}}
            write_json(runtime_seal.seal_path(run), snapshot)
            with patch.object(runtime_seal, 'verify_images') as verify, \
                    patch.object(runtime_seal, 'phase_context', return_value=snapshot) as live:
                runtime_seal.verify_run(run, live=True)
                verify.assert_called_once_with(snapshot)
                live.return_value = {**snapshot, 'profile_sha256': 'other',
                                     'runtime': {'sample-broker': {'image_id': 'private-placeholder'}}}
                with self.assertRaisesRegex(ValueError, 'runtime profile differs from seal: sample-broker'):
                    runtime_seal.verify_run(run, live=True)

    def test_restarting_monitor_is_observed_without_releasing_store_writer_checks(self):
        state = {'Running': True, 'Restarting': True, 'Status': 'restarting', 'Pid': 0}
        item = {'Config': {'Labels': {'com.docker.compose.project': 'ukmesh-full',
                                     'com.docker.compose.service': 'prometheus'}},
                'State': state, 'Image': 'image', 'Id': 'id'}
        self.assertEqual(describe_consumer('ukmesh-full-prometheus-1', item, identity=True)['refs'], {})
        for name in ('ukmesh-full-backend-1', 'ukmesh-full-alert-receiver-1'):
            with self.assertRaises(ValueError):
                describe_consumer(name, item, identity=True)
        item['Config']['Env'] = ['DATABASE_URL=postgresql://meshcore_worker@ukmesh-sample-db:5432/meshcore']
        with self.assertRaisesRegex(ValueError, 'ownership is unknown'):
            describe_consumer('ukmesh-full-prometheus-1', item, identity=True)
