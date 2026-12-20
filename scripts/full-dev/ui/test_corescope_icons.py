"""Regression coverage for icon assets served below the HTTPS DEV mount."""

from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET
from defusedxml.ElementTree import parse as parse_svg

from corescope_icons import SYMBOL, prepare, version


class CoreScopeIconsTest(unittest.TestCase):
    def test_rebase_and_version_staged_assets_without_duplicate_symbols(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sprite = root / 'icons/phosphor-sprite.svg'
            sprite.parent.mkdir()
            sprite.write_text('<svg xmlns="http://www.w3.org/2000/svg"><symbol id="ph-database"/></svg>')
            script = root / 'live.js'
            script.write_text('var icon = \'<use href="/icons/phosphor-sprite.svg#ph-funnel"/>\';')
            document = root / 'index.html'
            document.write_text('<script src="live.js?v=old"></script>'
                                '<script src="vendor/unchanged.js?v=old"></script>'
                                "<use href='/icons/phosphor-sprite.svg#ph-database'/>")

            self.assertEqual(prepare(root), 3)
            symbols = [node.attrib['id'] for node in parse_svg(sprite).getroot().iter(SYMBOL)]
            self.assertEqual(symbols, ['ph-database', 'ph-funnel'])
            self.assertIn('Copyright (c) 2023 Phosphor Icons', sprite.read_text())
            sprite_url = '/tools/corescope/icons/phosphor-sprite.svg?v=' + version(sprite.read_text())
            self.assertIn(sprite_url + '#ph-funnel', script.read_text())
            self.assertIn(sprite_url + '#ph-database', document.read_text())
            self.assertIn(f'src="live.js?v={version(script.read_text())}"', document.read_text())
            self.assertIn('src="vendor/unchanged.js?v=old"', document.read_text())
            self.assertEqual(prepare(root), 0)


if __name__ == '__main__':
    unittest.main()
