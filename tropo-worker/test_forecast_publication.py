"""Exercise public forecast files with synthetic fields and no GFS network access."""
import datetime as dt
import json
import tempfile
import unittest
import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

import numpy as np
import tropo_worker as forecast


class ForecastPublication(unittest.TestCase):
    def setUp(self):
        self.work = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(self.work)
        self.cycle = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        self.index = np.array([[25., 100.], [75., 50.]])
        self.mask = np.array([[True, False], [True, False]])
        self.meta = dict(lat0=50., lon0=-2., dlat=.25, dlon=.25, ni=2, nj=2)
        self.enterContext(patch.object(forecast, 'fetch_grib', return_value=b'fixture'))
        self.enterContext(patch.object(forecast, 'parse_grib', return_value=({}, self.meta)))
        self.enterContext(patch.object(forecast, 'load_land_mask', return_value=self.mask))
        self.enterContext(patch.object(forecast, 'compute_index', side_effect=lambda _: (self.index, self.index)))
        self.enterContext(patch.object(forecast, 'log'))

    def publish(self):
        forecast.run(self.work, self.cycle, (0, 3))
        return json.loads((self.root / 'index.json').read_text())

    def test_readers_with_earlier_manifest_can_fetch_its_original_images(self):
        old = self.publish()
        first = self.root / old['steps'][0]['file']
        image = first.read_bytes()
        self.index[:] = 140
        new = self.publish()
        second = self.root / new['steps'][0]['file']
        self.assertEqual(first.read_bytes(), image)
        self.assertNotEqual(second.read_bytes(), image)
        self.assertEqual(old['steps'][0]['max_index'], 75.)

    def test_missing_land_observations_preserve_the_last_complete_forecast(self):
        old = self.publish()
        self.index[self.mask] = np.nan
        with self.assertRaisesRegex(ValueError, 'land'):
            self.publish()
        self.assertEqual(json.loads((self.root / 'index.json').read_text()), old)
        self.assertTrue(all((self.root / step['file']).is_file() for step in old['steps']))

    def test_default_invocation_publishes_all_five_days(self):
        with patch.object(sys, 'argv', ['tropo_worker.py', '--out', self.work, '--cycle', self.cycle.isoformat()]):
            self.assertEqual(forecast.main(), 0)
        manifest = json.loads((self.root / 'index.json').read_text())
        self.assertEqual([step['forecast_hour'] for step in manifest['steps']], list(range(0, 121, 3)))
        self.assertTrue(all((self.root / step['file']).is_file() for step in manifest['steps']))

    def test_late_earlier_cycle_cannot_replace_the_published_forecast(self):
        newer = self.publish()
        forecast.run(self.work, self.cycle - dt.timedelta(hours=6), (0, 3))
        self.assertEqual(json.loads((self.root / 'index.json').read_text()), newer)

    def test_failed_second_step_keeps_old_manifest_and_images(self):
        old = self.publish()
        original = (self.root / old['steps'][0]['file']).read_bytes()
        self.index[:] = 149
        with patch.object(forecast, 'fetch_grib', side_effect=[b'fixture', OSError('offline')]):
            with self.assertRaisesRegex(OSError, 'offline'):
                self.publish()
        self.assertEqual(json.loads((self.root / 'index.json').read_text()), old)
        self.assertEqual((self.root / old['steps'][0]['file']).read_bytes(), original)


    def test_retention_removes_only_expired_worker_generations(self):
        old = self.publish()
        retired = (self.root / old['steps'][0]['file']).parent
        foreign = self.root / 'forecast-local'
        foreign.mkdir()
        earlier = time.time() - 8 * 86400
        for path in (retired, foreign):
            os.utime(path, (earlier, earlier))
        new = self.publish()
        self.assertFalse(retired.exists())
        self.assertTrue(foreign.is_dir())
        self.assertTrue((self.root / new['steps'][0]['file']).is_file())
