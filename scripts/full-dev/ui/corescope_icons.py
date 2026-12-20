#!/usr/bin/env python3
"""Prepare the icon sprite and its references for the HTTPS DEV CoreScope mount."""

import argparse
import hashlib
from pathlib import Path
import re
import xml.etree.ElementTree as ET
from defusedxml.ElementTree import fromstring as parse_svg_string

SVG_NS = 'http://www.w3.org/2000/svg'
SYMBOL = f'{{{SVG_NS}}}symbol'
SPRITE_PATH = '/tools/corescope/icons/phosphor-sprite.svg'
SPRITE_REFERENCE = re.compile(
    r'(?<![\w./-])(?:/tools/corescope)?/icons/phosphor-sprite\.svg(?:\?v=[\w-]+)?'
)
ASSET_REFERENCE = re.compile(
    r'''(\b(?:src|href)=)(["'])([\w-]+\.(?:js|css))(?:\?v=[\w-]+)?\2'''
)
ADDITIONS = Path(__file__).with_name('corescope-icon-additions.svg')


def version(contents):
    return hashlib.sha256(contents.encode()).hexdigest()[:12]


def complete_sprite(contents):
    existing = {symbol.get('id') for symbol in parse_svg_string(contents).iter(SYMBOL)}
    parser = ET.XMLParser(target=ET.TreeBuilder(insert_comments=True))
    extras = ET.parse(ADDITIONS, parser).getroot()
    missing = [symbol for symbol in extras if symbol.tag == SYMBOL and symbol.get('id') not in existing]
    if not missing:
        return contents

    ET.register_namespace('', SVG_NS)
    license_comments = [node for node in extras if node.tag is ET.Comment]
    additions = ''.join(ET.tostring(node, encoding='unicode') for node in license_comments + missing)
    closing = contents.rindex('</svg>')
    return contents[:closing] + additions + contents[closing:]


def prepare(directory):
    sprite = directory / 'icons/phosphor-sprite.svg'
    original_sprite = sprite.read_text()
    updated_sprite = complete_sprite(original_sprite)
    sprite_url = f'{SPRITE_PATH}?v={version(updated_sprite)}'

    originals = {path: path.read_text() for path in sorted(directory.iterdir())
                 if path.is_file() and path.suffix in ('.html', '.js', '.css')}
    assets = {path: SPRITE_REFERENCE.sub(sprite_url, contents) for path, contents in originals.items()}
    versions = {path.name: version(contents) for path, contents in assets.items()
                if path.suffix in ('.js', '.css') and sprite_url in contents}

    def version_reference(match):
        attr, quote, name = match.groups()
        if name not in versions:
            return match[0]
        return f'{attr}{quote}{name}?v={versions[name]}{quote}'

    if updated_sprite != original_sprite:
        sprite.write_text(updated_sprite)
    changed = int(updated_sprite != original_sprite)
    # Write documents after the scripts and styles they reference.
    for path in sorted(assets, key=lambda asset: asset.suffix == '.html'):
        contents = assets[path]
        if path.suffix == '.html':
            contents = ASSET_REFERENCE.sub(version_reference, contents)
        if contents != originals[path]:
            path.write_text(contents)
            changed += 1
    return changed


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path, help='staged CoreScope public directory')
    print(f'Prepared {prepare(parser.parse_args().directory)} CoreScope assets.')
