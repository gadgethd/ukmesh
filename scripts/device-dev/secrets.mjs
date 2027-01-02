// Generate new secrets for one isolated relay. Never use the conventional broker files.
import { chmodSync, mkdirSync, writeFileSync } from 'node:fs';
import { randomBytes, pbkdf2Sync } from 'node:crypto';
import { join, resolve } from 'node:path';
const dir = resolve(process.argv[2] || '.device-dev');
mkdirSync(dir, { mode: 0o700 });
const save = (file, content, mode = 0o600) =>
  writeFileSync(join(dir, file), content, { mode, flag: 'wx' });
const secret = () => randomBytes(32).toString('base64url');
save('seal', secret());
const lines = ['gateway','connector'].map(user => {
  const password = secret();
  save(user, password);
  const salt = randomBytes(12);
  const hash = pbkdf2Sync(password, salt, 101, 64, 'sha512');
  return user + ':$7$101$' + salt.toString('base64') + '$' + hash.toString('base64');
});
// The broker runs with its own UID. Mount only this hash file, never the directory.
save('passwd', lines.join('\n')+'\n', 0o644);
// Also work under umask 077. Its parent stays private on the host.
chmodSync(join(dir, 'passwd'), 0o644);
