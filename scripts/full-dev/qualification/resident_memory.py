"""Reconcile running DEV containers with their declared cgroup memory policy."""

import json

from common import docker, service_manifest
from resources import container_cgroup, memory_limit_evidence, memory_limits_match


PROJECTS = ('ukmesh-full', 'ukmesh-companions', 'ukmesh-sample')


def reconcile_containers() -> int:
    resident_names = {service['container'] for service in service_manifest()['services']
                      if service.get('kind', 'container') == 'container' and 'container' in service}
    identifiers = []
    for project in PROJECTS:
        listing = docker(['ps', '-q', '--no-trunc', '--filter', f'label=com.docker.compose.project={project}'])
        identifiers.extend(listing.stdout.decode().split())
    if not identifiers:
        raise RuntimeError('no running DEV containers were found')
    containers = json.loads(docker(['inspect', *identifiers]).stdout)
    corrected = 0
    for container in containers:
        name = container['Name'].lstrip('/')
        if name not in resident_names or container['Config']['Labels'].get('com.docker.compose.project') not in PROJECTS:
            continue
        state = container['State']
        if not state['Running']:
            continue
        host = container['HostConfig']
        group = container_cgroup(state['Pid'])
        evidence = memory_limit_evidence(group, host)
        if memory_limits_match(evidence):
            continue
        memory = evidence['memory_limit_bytes']
        if not (memory > 0 and evidence['memory_swap_limit_bytes'] == evidence['effective_memory_max'] == memory):
            raise RuntimeError(f'{name} does not have a consistent finite RAM and no-swap policy')
        docker(['update', '--memory', str(memory), '--memory-swap', str(memory), container['Id']])
        after = json.loads(docker(['inspect', container['Id']]).stdout)[0]
        latest = after['State']
        if not latest['Running'] or latest['Pid'] != state['Pid'] or latest['StartedAt'] != state['StartedAt']:
            raise RuntimeError(f'{name} changed process while applying its memory policy')
        if not memory_limits_match(memory_limit_evidence(group, after['HostConfig'])):
            raise RuntimeError(f'{name} cgroup memory policy was not applied by Docker')
        corrected += 1
    return corrected


if __name__ == '__main__':
    print(f'DEV container swap limits reconciled: {reconcile_containers()}')
