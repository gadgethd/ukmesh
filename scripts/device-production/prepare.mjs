// Prepare a new, offline release directory. No running service is changed.
import assert from 'node:assert/strict';
import { chmod, mkdir, readFile, writeFile } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { checkSetup } from '../device-dev/verify-setup.mjs';

const [source, state] = process.argv.slice(2);
assert.ok(source && state && isAbsolute(state), 'Pass the reviewed firmware folder and an absolute, new output directory');
const { files, manifest } = await checkSetup(source);
const policy = await readFile(new URL('../../anubis/botPolicy.yaml',import.meta.url),'utf8');
assert.equal(policy.match(/^bots:$/gm)?.length,1);
const scoped = policy.replace(/^bots:$/m, `bots:
  # Only this website exposes the signed MQTT socket. Devices cannot solve a browser challenge.
  - name: signed-device-socket
    path_regex: ^/mqtt-device$
    action: ALLOW`);
const firmware = join(state,'mcrs-firmware');
const revision = join(firmware, JSON.parse(manifest).revision);
await mkdir(state, {mode:0o700});
for (const dir of [firmware,revision]) {
  await mkdir(dir);
  await chmod(dir,0o755);
}
async function install(file,bytes) {
  await writeFile(file,bytes,{flag:'wx'});
  await chmod(file,0o644);
}
for (const [file,bytes] of files) await install(join(revision,file),bytes);
await install(join(firmware,'catalog.json'),manifest);
await checkSetup(firmware);
await install(join(state,'botPolicy.yaml'),scoped);
await mkdir(join(state,'updates'),{mode:0o700});
console.info('Prepared verified firmware and website policy. Provision separate relay files before enabling the services.');
