from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from common import digest, read_json, write_json
from report import REQUIRED
import rehearsal
import runtime_seal


class Rehearsal(TestCase):
    def test_failed_workload_still_runs_cleanup(self):
        with TemporaryDirectory() as directory:
            run = Path(directory)
            with patch.object(rehearsal, 'execute', side_effect=InterruptedError('publication stopped')), \
                    patch.object(rehearsal, 'cleanup') as cleanup:
                with self.assertRaises(InterruptedError):
                    rehearsal.run_rehearsal(run, fixtures=('sample', 'one', 'ten'))
                cleanup.assert_called_once()
            state = read_json(rehearsal.receipt(run))
            self.assertEqual((state['workload'], state['cleanup']), ('failed', 'passed'))

    def test_report_pass_survives_interrupted_cleanup_without_rerunning_workload(self):
        with TemporaryDirectory() as directory:
            run = Path(directory)
            scope = {'run_id': run.name, 'source': {'revision': 'candidate'}, 'profile_sha256': 'profile'}
            write_json(runtime_seal.seal_path(run), scope)

            def completed_report(*_):
                evidence = []
                for name in REQUIRED:
                    path = run / ('reads-native.json' if name == 'reads' else name + '.json')
                    write_json(path, {'passed': True})
                    evidence.append({'phase': name, 'passed': True, 'sha256': digest(path)})
                write_json(run / 'report-production.json', {'passed': True, 'context': scope, 'phases': evidence})
                raise InterruptedError('lost controller after report')

            with patch.object(rehearsal, 'execute', side_effect=completed_report) as execute, \
                    patch.object(rehearsal, 'cleanup', side_effect=[RuntimeError('cleanup interrupted'), None]):
                with self.assertRaisesRegex(RuntimeError, 'cleanup interrupted'):
                    rehearsal.run_rehearsal(run, fixtures=('sample', 'one', 'ten'))
                self.assertEqual(rehearsal.run_rehearsal(run),
                                 {'passed': True, 'workload': 'passed', 'cleanup': 'passed'})
                execute.assert_called_once()
            write_json(run / 'resources.json', {'passed': False})
            self.assertFalse(rehearsal.verified_completed_report(run))
