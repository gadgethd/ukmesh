"""Bind the existing compressed-boundary proof to the owned sample and its runtime."""
import hashlib
import json
from pathlib import Path

from benchmarks import active_fixture
from common import REPO, command, digest, docker, sql, utc_now, write_json
from target_safety import managed_publisher

SOURCES = {
    'scripts/full-dev/test-maintenance.mjs',
    'backend/src/db/migrations/151_bounded_hypertable_maintenance.sql',
    'backend/src/db/migrations/152_bound_retention_calendar_intervals.sql',
}
DEFINITION = "SELECT pg_get_functiondef('ops.prune_expired_hypertable(regclass,interval)'::regprocedure)"


@managed_publisher
def maintenance_sample(run: Path) -> dict:
    fixture = active_fixture()
    if fixture['kind'] != 'sample':
        raise ValueError('positive maintenance checks require the owned small sample')
    main = next(store for store in fixture['databases'] if store['label'] == 'ukmesh')
    database = main['database']
    result = command(['node', '--max-old-space-size=256', 'scripts/full-dev/test-maintenance.mjs', database],
                     timeout=300)
    native = json.loads(result.stdout.splitlines()[-1])
    if native.get('passed') is not True:
        raise RuntimeError('the owned maintenance sample failed')
    path = run / 'sample-maintenance-receipt.json'
    write_json(path, native)
    definition = sql(main['container'], database, main['user'], DEFINITION)
    image = json.loads(docker(['inspect', 'ukmesh-full-backend-1']).stdout)[0]['Image']
    proof = {
        'passed': True, 'at': utc_now(), 'backend_image_id': image,
        'fixture_token': fixture['token'], 'target': database,
        'installed_function_sha256': hashlib.sha256(definition.encode()).hexdigest(),
        'receipt': str(path), 'receipt_sha256': digest(path),
        'sources': {name: digest(REPO / name) for name in SOURCES},
    }
    write_json(run / 'sample-maintenance.json', proof)
    return proof
