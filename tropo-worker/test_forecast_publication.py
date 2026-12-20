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
from PIL import Image
import tropo_worker as forecast


class ForecastLand(unittest.TestCase):
    meta = dict(lat0=49., lon0=348., dlat=.25, dlon=.25, ni=69, nj=53)

    @staticmethod
    def cell(lat, lon):
        return int((lat - 49) * 4), int((lon + 12) * 4)

    def test_glass_uses_only_the_pinned_gbr_feature(self):
        land = forecast.load_land_mask(self.meta, glass=True)
        self.assertEqual(land.sum(), 535)
        self.assertEqual(forecast.load_land_mask(self.meta).sum(), 527)
        # Great Britain, Northern Ireland, Lewis, Orkney and Shetland.
        for point in [(52., -1.), (54.5, -6.), (58.25, -6.5), (59., -3.), (60.25, -1.25)]:
            self.assertTrue(land[self.cell(*point)], point)
        for point in [(54.25, -4.5), (53.25, -6.25), (50.25, 2.5), (55., 3.)]:
            self.assertFalse(land[self.cell(*point)], point)
        # No standard 0.25° sample lands on Jersey or Guernsey.
        islands = forecast.load_land_mask(
            dict(lat0=49.2, lon0=-2.6, dlat=.25, dlon=.1, ni=6, nj=10), glass=True)
        self.assertFalse(islands[0, 5])
        self.assertFalse(islands[1, 0])

    def test_holes_and_empty_masks_cannot_contribute_peaks(self):
        polygon = [[[-1, -1], [3, -1], [3, 3], [-1, 3], [-1, -1]],
                   [[.5, .5], [.5, 1.5], [1.5, 1.5], [1.5, .5], [.5, .5]]]
        boundary = {"features": [{"properties": {"adm0_a3": "GBR"},
                                  "geometry": {"type": "Polygon", "coordinates": polygon}}]}
        meta = dict(lat0=0., lon0=0., dlat=1., dlon=1., ni=3, nj=3)
        with patch.object(forecast.json, "load", return_value=boundary):
            land = forecast.load_land_mask(meta, glass=True)
        self.assertEqual(land.sum(), 8)
        self.assertFalse(land[1, 1])
        with self.assertRaisesRegex(ValueError, "land"):
            forecast.peak_location(np.ones((3, 3)), meta, np.zeros_like(land))

    def test_grib_layers_must_match_the_requested_footprint_and_each_other(self):
        field = dict(shortName="t", level=1000, Ni=69, Nj=53, gridType="regular_ll", scanningMode=64,
                     latitudeOfFirstGridPointInDegrees=49., longitudeOfFirstGridPointInDegrees=348.,
                     latitudeOfLastGridPointInDegrees=62., longitudeOfLastGridPointInDegrees=5.,
                     jDirectionIncrementInDegrees=.25, iDirectionIncrementInDegrees=.25)
        with patch.object(forecast, "eccodes") as codes:
            codes.codes_get.side_effect = lambda layer, key: layer[key]
            codes.codes_get_values.return_value = np.full(53 * 69, 290.)
            for change in [{"gridType": "rotated_ll"}, {"latitudeOfFirstGridPointInDegrees": 49.25},
                           {"longitudeOfFirstGridPointInDegrees": 348.25}, {"Ni": 68}, {"Nj": 52},
                           {"iDirectionIncrementInDegrees": .5, "Ni": 35},
                           {"jDirectionIncrementInDegrees": .5, "Nj": 27},
                           {"latitudeOfLastGridPointInDegrees": 61.75},
                           {"longitudeOfLastGridPointInDegrees": 4.75}]:
                codes.codes_grib_new_from_file.side_effect = [{**field, **change}, None]
                with self.subTest(change=change), self.assertRaisesRegex(ValueError, "forecast bounds"):
                    forecast.parse_grib(b"fixture")
            codes.codes_get_values.assert_not_called()
            for change, reason in [({"scanningMode": 0}, "scanning mode"),
                                   ({"latitudeOfFirstGridPointInDegrees": 49.25}, "different grids")]:
                codes.codes_grib_new_from_file.side_effect = [field, {**field, **change, "level": 975}, None]
                with self.assertRaisesRegex(ValueError, reason):
                    forecast.parse_grib(b"fixture")
            for west in [-12., 348.]:
                layers = [{**field, "level": level, "shortName": short, "longitudeOfFirstGridPointInDegrees": west}
                          for level in forecast.LEVELS for short in ("t", "r", "gh")]
                codes.codes_grib_new_from_file.side_effect = [*layers, None]
                _, meta = forecast.parse_grib(b"fixture")
                self.assertEqual(meta, {**self.meta, "lon0": west})

    def test_stronger_foreign_and_sea_peaks_and_partial_cells_do_not_count(self):
        land = forecast.load_land_mask(self.meta, glass=True)
        index = np.full(land.shape, 150.)
        duct = np.full(land.shape, 80.)
        index[land] = np.nan
        for lat, lon, value, strength in [(60.25, -1.25, 120., 22.), (54.5, -6., 90., 0.),
                                          (52., -1., 20., 0.), (59., -3., 145., np.nan)]:
            index[self.cell(lat, lon)] = value
            duct[self.cell(lat, lon)] = strength
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(forecast, "fetch_grib", return_value=b"fixture"))
        self.enterContext(patch.object(forecast, "parse_grib", return_value=({}, self.meta)))
        self.enterContext(patch.object(forecast, "compute_index", return_value=(index, duct)))
        forecast.run(str(root), dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc), (0,), glass=True)
        manifest = json.loads((root / "index.json").read_text())
        self.assertEqual(manifest["index_scope"], "GBR-land")
        self.assertEqual(manifest["index_basis"], "UK land cells (Natural Earth 1:10m GBR boundary)")
        self.assertEqual(manifest["land_cells"], 535)
        step = manifest["steps"][0]
        self.assertEqual(step["peak"], {"lat": 60.25, "lon": -1.25})
        self.assertEqual((step["max_index"], step["peak_duct"]), (120., 22.))
        self.assertEqual((step["pct_strong"], step["pct_ducting"]), (66.7, 33.3))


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
        self.enterContext(patch.object(forecast, 'load_land_mask', side_effect=lambda _, **kw: self.mask))
        self.enterContext(patch.object(forecast, 'compute_index', side_effect=lambda _: (self.index, self.index)))
        self.enterContext(patch.object(forecast, 'log'))

    def publish(self):
        forecast.run(self.work, self.cycle, (0, 3))
        return json.loads((self.root / 'index.json').read_text())

    def test_public_files_are_readable_by_the_web_server_with_a_private_umask(self):
        previous = os.umask(0o077)
        try:
            manifest = self.publish()
        finally:
            os.umask(previous)
        self.assertEqual((self.root / 'index.json').stat().st_mode & 0o777, 0o644)
        for step in manifest['steps']:
            frame = self.root / step['file']
            self.assertEqual(frame.parent.stat().st_mode & 0o777, 0o755)
            self.assertEqual(frame.stat().st_mode & 0o777, 0o644)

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

    def test_glass_shows_quiet_cells_and_matches_statistics_for_identical_fixture_masks(self):
        self.index = np.full((12, 14), 22.)
        self.meta.update(nj=12, ni=14)
        self.mask = np.ones_like(self.index, dtype=bool)
        old = self.publish()
        self.assertNotIn("index_scope", old)
        self.assertIn("1:50m", old["index_basis"])
        with patch.object(sys, 'argv', ['tropo_worker.py', '--glass', '--out', self.work,
                                       '--hours', '0-3', '--cycle', self.cycle.isoformat()]):
            self.assertEqual(forecast.main(), 0)
        new = json.loads((self.root / 'index.json').read_text())
        self.assertEqual(new['bounds'], old['bounds'])
        self.assertEqual(len(new['steps']), 2)
        for step, original in zip(new['steps'], old['steps']):
            self.assertEqual({**step, 'file': original['file']}, original)
            with Image.open(self.root / original['file']) as image:
                self.assertEqual(image.getchannel('A').getextrema(), (0, 0))
            with Image.open(self.root / step['file']) as image:
                self.assertEqual(image.size, (new['width'], new['height']))
                self.assertLess(new['width'], old['width'])
                self.assertEqual(image.getpixel((28, 24)), (0, 207, 227, 196))
                self.assertEqual(image.getpixel((0, 24))[3], 0)
                self.assertTrue(0 < image.getpixel((5, 24))[3] < 196)

    def test_shifted_grid_or_broadcastable_shape_preserves_the_previous_forecast(self):
        old = self.publish()
        with patch.object(forecast, "parse_grib", side_effect=[({}, self.meta), ({}, {**self.meta, "lon0": -1.75})]):
            with self.assertRaisesRegex(ValueError, "grid"):
                self.publish()
        with patch.object(forecast, "compute_index", return_value=(self.index, self.index[:1])):
            with self.assertRaisesRegex(ValueError, "grid"):
                self.publish()
        self.assertEqual(json.loads((self.root / "index.json").read_text()), old)

    def test_glass_map_follows_web_mercator_and_preserves_direction(self):
        # A linear ramp in degrees exposes the latitude at each output row.
        latitudes = np.array([[49.], [55.5], [62.]])
        with patch.object(forecast, 'GLASS_SCALE', 1):
            image = forecast.mercator_grid(latitudes + np.array([-1., 0., 1.]))
        self.assertAlmostEqual(image[1, 1], 56.04310834)
        self.assertTrue(np.all(np.diff(image, axis=0) < 0))
        self.assertTrue(np.all(np.diff(image, axis=1) > 0))

    def test_glass_sampling_preserves_thresholds_and_missing_cells(self):
        cells = np.zeros((12, 14))
        cells[6, 7] = 99.9
        field = forecast.mercator_grid(cells)
        self.assertGreaterEqual(field.min(), 0)
        self.assertLess(field.max(), 100)
        path = self.root / 'test.png'
        for value, expected in [(0., (8, 52, 106, 0)), (np.nan, (8, 52, 106, 0)),
                                (100., (239, 68, 68, 220)), (150., (217, 70, 239, 230))]:
            with self.subTest(value=value):
                forecast.render_glass_png(np.full_like(cells, value), str(path))
                with Image.open(path) as image:
                    self.assertEqual(image.getpixel((28, 24)), expected)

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
