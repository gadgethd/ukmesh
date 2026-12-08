"""Verify public journal identities using only generated traffic on an owned fixture."""
import json
from pathlib import Path
import re

from common import REPO, command, sql, write_json
from traffic import hex_list


def cursor_head(main: dict) -> str:
    cursor = sql(main['container'], main['database'], main['user'], """
        SELECT GREATEST(COALESCE((SELECT max(seq) FROM mesh.ingest_observation_ledger),0), floor)::text
          FROM mesh.socket_packet_retention WHERE singleton
    """)
    if not re.fullmatch(r'0|[1-9][0-9]{0,18}', cursor):
        raise ValueError('public socket journal cursor is unavailable')
    return cursor


def expected_events(main: dict, cursor: str, plans: list[dict]) -> list[dict]:
    hashes = hex_list([value for plan in plans for value in plan['ukmeshHashes']], 64)
    if not re.fullmatch(r'0|[1-9][0-9]{0,18}', cursor) or any(plan.get('synthetic') is not True for plan in plans):
        raise ValueError('socket restart proof requires a valid cursor and invented traffic')
    rows = json.loads(sql(main['container'], main['database'], main['user'], f"""
        SELECT COALESCE(json_agg(json_build_object('cursor', l.seq::text, 'id', l.socket_event_id) ORDER BY l.seq), '[]')
          FROM mesh.ingest_observation_ledger l
          JOIN mesh.packets p ON p.time=l.observed_at AND p.observation_id=l.observation_id
         WHERE l.seq > {cursor}::bigint AND l.packet_hash IN ({hashes}) AND l.socket_event_id IS NOT NULL
           AND p.visibility_ok AND NOT p.is_private AND p.network = 'ukmesh'
    """))
    count = sum(plan['expected']['ukmesh']['packets'] for plan in plans)
    if len(rows) != count or len({row['id'] for row in rows}) != count:
        raise ValueError('invented traffic is missing distinct public socket journal identities')
    return rows


def verify_replay(directory: Path, label: str, cursor: str, events: list[dict], *,
                  previous: list[dict] | None = None) -> dict:
    """Keep identities in protected working evidence and return aggregate counts."""
    request = directory / (label + '-socket-request.json')
    write_json(request, {'cursor': cursor, 'events': events, 'previous': previous or []})
    proof = command(['node', str(REPO / 'scripts/full-dev/qualification/socket-recovery.mjs'), str(request)],
                    check=False, timeout=35)
    if proof.returncode:
        raise RuntimeError('public sockets did not replay the expected identities in order after reconnect')
    return json.loads(proof.stdout)
