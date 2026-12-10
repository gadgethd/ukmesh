import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import sample_broker_artifact as broker


class SampleBrokerArtifact(TestCase):
    def test_repeated_starts_reuse_the_built_image_and_rebuild_on_input_or_tag_drift(self):
        with TemporaryDirectory() as directory:
            receipt = Path(directory) / 'broker.json'
            compose = ['docker', 'compose']
            resolved = {'services': {'mqtt-log-init': {'image': 'mosquitto@sha256:' + 'a' * 64},
                                     'mqtt': {'image': 'sample:local'}}}
            with patch.object(broker, 'source_digest', return_value='v1') as source, \
                    patch.object(broker.subprocess, 'check_output', return_value=json.dumps(resolved)) as config, \
                    patch.object(broker.subprocess, 'run') as build, \
                    patch.object(broker, 'image_id', side_effect=[None, 'first', 'first', 'first',
                                                                  'second', 'changed', 'third']):
                broker.ensure_broker(compose, receipt)
                broker.ensure_broker(compose, receipt)
                self.assertEqual(build.call_count, 1)
                source.return_value = 'v2'
                broker.ensure_broker(compose, receipt)
                broker.ensure_broker(compose, receipt)
                self.assertEqual(build.call_count, 3)
                build.assert_called_with([*compose, 'build', '--provenance=false', 'mqtt'], check=True)
                config.assert_called_with([*compose, 'config', '--format', 'json', 'mqtt'], text=True)
