"""Pin the built DEV inputs and require the measured profile at each phase boundary."""
from pathlib import Path
import json

from common import STATE, digest, docker, read_json, write_json
from context import phase_context, source_state

BROKER = 'ukmesh-sample-mqtt'
RELEASE_SERVICES = ('ukmesh-full-backend-1', 'ukmesh-full-mqtt-ingest-1',
                    'ukmesh-full-app-ukmesh-1', 'ukmesh-full-website-ukmesh-1',
                    'ukmesh-full-website-dev-1', 'ukmesh-full-mosquitto-reloader-1')
PROMETHEUS = 'ukmesh-full-prometheus-1'


def seal_path(run: Path) -> Path:
    return run / 'runtime-seal.json'


def images(names: list[str], *, objects: str = 'container') -> list[dict]:
    inspected = json.loads(docker([objects, 'inspect', *names]).stdout)
    if len(inspected) != len(names):
        raise ValueError('incomplete inspection of sealed runtime inputs')
    return inspected


def create_seal(run: Path) -> dict:
    path = seal_path(run)
    if path.exists() or path.is_symlink():
        raise ValueError('this rehearsal already has a runtime seal')
    snapshot = phase_context(run)
    runtime = snapshot['runtime']
    if any(item.get('missing') for item in runtime.values()):
        raise ValueError('start the complete built runtime before sealing')
    revision = snapshot['source']['revision']
    selected = (BROKER, *RELEASE_SERVICES)
    inspected = images(list(selected))
    refs = {}
    for name, item in zip(selected, inspected, strict=True):
        if item['Name'] != '/' + name or item['Image'] != runtime[name]['image_id']:
            raise ValueError(f'runtime changed during inspection of {name}')
        refs[name] = {'ref': item['Config']['Image'], 'id': item['Image']}
    labels = images([refs[name]['id'] for name in RELEASE_SERVICES], objects='image')
    wrong = [name for name, artifact in zip(RELEASE_SERVICES, labels, strict=True)
             if (artifact['Config'].get('Labels') or {}).get('org.opencontainers.image.revision') != revision]
    if wrong:
        raise ValueError('rebuild candidate images for: ' + ', '.join(wrong))
    monitor = runtime[PROMETHEUS]
    if monitor['memory'] != 320 * 2**20 or monitor['memory_swap'] != monitor['memory']:
        raise ValueError('set the qualified 320 MiB Prometheus cap with container swap disabled')
    broker_receipt = STATE / 'runtime/sample-broker-artifact.json'
    if read_json(broker_receipt).get('id') != refs[BROKER]['id']:
        raise ValueError('build the sample broker through the DEV launcher before sealing')
    result = {
        **{key: snapshot[key] for key in ('run_id', 'source', 'profile_sha256', 'runtime')},
        'images': refs, 'broker_receipt_sha256': digest(broker_receipt),
    }
    verify_images(result)
    write_json(path, result)
    return {'passed': True}


def verify_images(seal: dict) -> None:
    if source_state() != seal['source']:
        raise ValueError('source or pinned companion content differs from the runtime seal')
    names = list(seal['images'])
    tag_refs = [seal['images'][name]['ref'] for name in names]
    inspected = images(tag_refs, objects='image')
    wrong = [name for name, artifact in zip(names, inspected, strict=True)
             if artifact['Id'] != seal['images'][name]['id']]
    if wrong:
        raise ValueError('sealed image references drifted for: ' + ', '.join(wrong))
    if digest(STATE / 'runtime/sample-broker-artifact.json') != seal['broker_receipt_sha256']:
        raise ValueError('broker build receipt differs from the runtime seal')


def verify_run(run: Path, *, live: bool = False) -> None:
    seal = read_json(seal_path(run))
    if seal['run_id'] != run.name:
        raise ValueError('runtime seal belongs to a different evidence run')
    verify_images(seal)
    if live:
        current = phase_context(run)
        if seal['profile_sha256'] != current['profile_sha256']:
            changed = [name for name in sorted(seal['runtime'].keys() | current['runtime'].keys())
                       if seal['runtime'].get(name) != current['runtime'].get(name)]
            raise ValueError('runtime profile differs from seal: ' + ', '.join(changed or ['Compose configuration']))
