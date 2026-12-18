import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

// Only the Glass staging copy is changed. The response stays static, even if
// the dependency tree is unavailable on the machine serving the site.
export function renderProjectVersions(root, documentPath) {
  const read = (...path) => readFileSync(join(root, ...path), 'utf8');
  const packages = ['frontend', 'backend'].map(project => {
    const manifest = JSON.parse(read(project, 'package.json'));
    const { packages } = JSON.parse(read(project, 'package-lock.json'));
    return [project, { manifest, packages }];
  });
  const projects = new Map(packages);
  const source = readFileSync(documentPath, 'utf8');
  const html = source.replace(/\{\{version:([^}]+)\}\}/g, (_, id) => {
    let version;
    if (id === 'node') {
      version = read('Dockerfile.backend').match(/^FROM node:(\d+)-/m)?.[1];
    } else if (id === 'hopreach') {
      version = read('rf-coverage', 'SOURCE-OFFER.md').match(/\[UKMesh HopReach v([^\]]+)\]/)?.[1];
    } else {
      const [project, name] = id.split(':');
      const { manifest, packages } = projects.get(project) ?? {};
      const field = manifest?.dependencies?.[name] ? 'dependencies' : 'devDependencies';
      const requirement = manifest?.[field]?.[name];
      if (!requirement || requirement !== packages[''][field]?.[name]) {
        throw new Error('Update the package declaration and lockfile for ' + id);
      }
      version = packages['node_modules/' + name]?.version;
    }
    if (!version || !/^\d[0-9a-z.+-]*$/i.test(version)) throw new Error('Unknown version for ' + id);
    return '<span class="lib-card__version">v' + version + '</span>';
  });
  if (html === source || html.includes('{{')) throw new Error('Missing or invalid project versions');
  writeFileSync(documentPath, html);
}
