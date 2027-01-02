// Generate a new file from a copy of the DEV site's nginx.conf. Never edit
// the running proxy or write over an existing staged configuration.
import { readFile, writeFile } from 'node:fs/promises';
const [input, output] = process.argv.slice(2);
if (!input || !output) throw new Error('Expected a DEV Nginx source and new output path.');
const source = await readFile(input, 'utf8');
const anchor = '    location = /mqtt {';
const api = 'location /api/ {';
if (source.split(anchor).length !== 2 || source.includes('/mqtt-device') || source.includes('device-locations.conf') ||
    source.includes('$dev_observer_access') || source.split(api).length !== 2 ||
    !['$dev_site_client_ip', '$enrollment_upgrade', 'resolver 127.0.0.11'].every(part => source.includes(part))) {
  throw new Error('Unrecognised DEV configuration. Review its upstream and proxy trust settings.');
}
// The owner dashboard sends full public keys in query strings as well as paths.
// Apply this filter at the outer DEV ingress, too.
const privacy = `map $uri $dev_observer_access {
    default 1;
    ~*^/(?:mqtt-device|api/(?:owner/(?:observers|packet-sharing|live|live-last-hop)|device-enrollment))(/|$) 0;
}
`;
const site = source
  .replace(api,api+'\n        access_log /var/log/nginx/access.log main if=$dev_observer_access;')
  .replace(anchor,'    include /etc/nginx/device-locations.conf;\n'+anchor);
await writeFile(output,privacy+site,{flag:'wx',mode:0o644});
