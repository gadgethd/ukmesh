"""Reuse the exact locally built broker while its build inputs are unchanged."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).with_name('qualification')))
from common import REPO, write_json


def source_digest(root: Path) -> str:
    context = root / 'scripts/local-sample/mosquitto'
    expected = (context / 'Dockerfile', context / 'session-accounting.patch')
    if not all(path.is_file() for path in expected):
        raise ValueError('sample broker build inputs are missing')
    digest = hashlib.sha256()
    for path in sorted(context.rglob('*')):
        if path.is_symlink() or not (path.is_dir() or path.is_file()):
            raise ValueError('sample broker build inputs must be regular files or directories')
        if path.is_file():
            digest.update(str(path.relative_to(context)).encode() + b'\0')
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def image_id(image: str) -> str | None:
    result = subprocess.run(['docker', 'image', 'inspect', '--format', '{{.Id}}', image],
                            capture_output=True, text=True, check=False)
    value = result.stdout.strip()
    return value if result.returncode == 0 and re.fullmatch(r'sha256:[0-9a-f]{64}', value) else None


def ensure_broker(compose: list[str], receipt: Path) -> None:
    source = source_digest(REPO)
    config = json.loads(subprocess.check_output([*compose, 'config', '--format', 'json', 'mqtt'], text=True))
    image = config['services'].get('mqtt', {}).get('image')
    if not isinstance(image, str) or not re.fullmatch(r'[a-z0-9._/-]+:[A-Za-z0-9._-]+', image):
        raise ValueError('sample broker needs one local image tag')
    try:
        previous = json.loads(receipt.read_text())
    except (FileNotFoundError, ValueError):
        previous = {}
    current = image_id(image)
    if current and previous == {'source': source, 'image': image, 'id': current}:
        return
    subprocess.run([*compose, 'build', '--provenance=false', 'mqtt'], check=True)
    current = image_id(image)
    if not current or source_digest(REPO) != source:
        raise ValueError('built sample broker could not be sealed to its build inputs')
    write_json(receipt, {'source': source, 'image': image, 'id': current})


if __name__ == '__main__':
    os.umask(0o077)
    receipt = REPO / 'plans/lean-runtime/runtime/sample-broker-artifact.json'
    receipt.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with receipt.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        ensure_broker(sys.argv[1:], receipt)
