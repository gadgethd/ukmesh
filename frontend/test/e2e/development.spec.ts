import {expect,test} from '@playwright/test';
import { WebSocketServer } from 'ws';
import { once } from 'node:events';
import {fixtures,vectorRoutes} from './basemapFixtures.js';
test('development renderer and worker load through queried TypeScript modules',async({page})=>{
 const errors:string[]=[];
 page.on('pageerror',e=>errors.push(e.message));
 page.on('console',m=>{if(m.type()==='error'&&/SyntaxError|TypeError|ReferenceError/.test(m.text()))errors.push(m.text());});
 await fixtures(page);await vectorRoutes(page,()=>false);
 await page.goto('/');
 await expect(page.locator('.map-area')).toHaveAttribute('data-basemap-state','healthy',{timeout:60000});
 expect(errors).toEqual([]);
});

test('an interrupted owner render cannot replace committed request callbacks or mutation ownership', async ({ page }) => {
  const first = 'A'.repeat(64), second = 'B'.repeat(64);
  let csrf: import('@playwright/test').Route | undefined;
  let write: import('@playwright/test').Route | undefined;
  let selected: string[] = [];
  const reads: string[] = [];
  await page.route('**/api/owner/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith('/csrf')) { csrf = route; return; }
    if (url.pathname.endsWith('/packet-sharing')) {
      if (route.request().method() === 'POST') { write = route; return; }
      const id = url.searchParams.get('nodeId') ?? first;
      reads.push(id);
      return route.fulfill({ json: { nodeId: id, featureEnabled: true, enabled: selected.length > 0,
        destinations: [{ id: 'relaylens', name: 'RelayLens', configured: true, selected: selected.includes('relaylens'),
          websiteUrl: null, description: null, lastForwardedAt: null }] } });
    }
    return route.fulfill({ json: {} });
  });
  const harness = '/test/e2e/ownerScopeHarness.tsx';
  await page.goto('/test/e2e/owner-scope.html');
  try {
    await expect(page.getByTestId('fixture-owner')).toHaveText(first);
    await page.getByRole('button', { name: 'Enable fixture sharing' }).click();
    await expect.poll(() => Boolean(csrf)).toBe(true);
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).transitionToB(); }, harness);
    await expect.poll(() => page.evaluate(async path => (await import(/* @vite-ignore */ path)).bWasRendered(), harness)).toBe(true);
    await expect(page.getByTestId('fixture-owner')).toHaveText(first);
    await csrf!.fulfill({ json: { csrfToken: 'fixture-csrf' } });
    await expect.poll(() => Boolean(write)).toBe(true);
    expect(write!.request().postDataJSON().nodeId).toBe(first);
    selected = ['relaylens'];
    await write!.fulfill({ json: { nodeId: first, enabled: true, destinationIds: selected } });
    await expect(page.getByTestId('fixture-destinations')).toHaveText('relaylens');
    expect(reads).not.toContain(second);
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).discardB(); }, harness);
    await expect(page.getByTestId('fixture-owner')).toHaveText(first);
    await expect(page.getByTestId('fixture-destinations')).toHaveText('relaylens');
  } finally {
    if (!page.isClosed()) await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).unmount(); }, harness).catch(() => {});
  }
});

test('a scope commit closes its old socket before passive cleanup and rejects buffered callbacks', async ({ page }) => {
  await fixtures(page); await vectorRoutes(page, () => false);
  const harness = '/test/e2e/socketScopeHarness.tsx';
  await page.goto('/');
  await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).mount(); }, harness);
  try {
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).emitCurrent('first'); }, harness);
    await expect(page.getByTestId('fixture-socket-messages')).toHaveText('A:1:first');
    expect(await page.evaluate(async path => (await import(/* @vite-ignore */ path)).commitB(), harness)).toBe(true);
    await expect(page.getByTestId('fixture-socket-messages')).toHaveText('A:1:first');
    await expect.poll(() => page.evaluate(async path => (await import(/* @vite-ignore */ path)).snapshot().length, harness)).toBe(2);
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).emitCurrent('second'); }, harness);
    await expect(page.getByTestId('fixture-socket-messages')).toHaveText('A:1:first,B:2:second');
    await expect(page.getByTestId('fixture-socket-status')).toHaveText('connected');
    const sockets = await page.evaluate(async path => (await import(/* @vite-ignore */ path)).snapshot(), harness);
    expect(sockets.map((socket: { url: string }) => new URL(socket.url).searchParams.get('network'))).toEqual(['socket-fixture-A', 'socket-fixture-B']);
    expect(sockets[0].readyState).toBe(3);
  } finally {
    if (!page.isClosed()) await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).unmount(); }, harness).catch(() => {});
  }
});

test('packet replay marks an expired interval through snapshot recovery and clears at a scope change', async ({ page }) => {
  await fixtures(page); await vectorRoutes(page, () => false);
  const harness = '/test/e2e/socketScopeHarness.tsx';
  await page.goto('/');
  await page.clock.install();
  await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).mount(); }, harness);
  const gap = page.getByText(/^Packet history gap/);
  try {
    await page.evaluate(async path => {
      const probe = await import(/* @vite-ignore */ path);
      probe.applySnapshot('42');
      probe.closeCurrent(1006);
    }, harness);
    await page.clock.fastForward(4050);
    const urls = () => page.evaluate(async path => (await import(/* @vite-ignore */ path)).snapshot().map(
      (s: { url: string }) => new URL(s.url).searchParams.get('cursor')), harness);
    expect(await urls()).toEqual([null, '42']);
    await expect(gap).toHaveCount(0);
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).closeCurrent(4009); }, harness);
    await expect(gap).toContainText('Reconnecting for a fresh snapshot');
    await page.clock.fastForward(6050);
    expect(await urls()).toEqual([null, '42', null]);
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).applySnapshot('80'); }, harness);
    await expect(gap).toContainText('Snapshot restored at');
    await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).commitB(); }, harness);
    await expect(gap).toHaveCount(0);
  } finally {
    if (!page.isClosed()) await page.evaluate(async path => { (await import(/* @vite-ignore */ path)).unmount(); }, harness);
  }
});

for (const malformed of ['invalid JSON', 'invalid compact snapshot']) {
  test(`the browser resumes after ${malformed} from its last applied packet`, async ({ page }) => {
    const server = new WebSocketServer({ host: '127.0.0.1', port: 0, path: '/ws' });
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;
    const cursors: Array<string | null> = [];
    const closeCodes: number[] = [];
    const packet = (cursor: string, data: string) => JSON.stringify({ type: 'packet', cursor, ts: 1, data });
    const snapshot = (cursor: string) => JSON.stringify({ type: 'initial_state', cursor, ts: 1,
      data: { nodes: [], packets: [], messages: [], viable_links: [] } });
    const bad = malformed === 'invalid JSON' ? '{' : JSON.stringify({
      type: 'initial_state', format: 'columns-v1', ts: 1, cursor: '11', data: {},
    });
    server.on('connection', (socket, request) => {
      cursors.push(new URL(request.url!, 'http://localhost').searchParams.get('cursor'));
      socket.on('close', code => closeCodes.push(code));
      if (cursors.length === 1) {
        socket.send([snapshot('9'), packet('10', 'first'), bad, packet('12', 'skipped')].join('\n'));
        socket.send(packet('13', 'queued'));
      } else {
        socket.send([snapshot('10'), packet('11', 'second'), packet('12', 'third')].join('\n'));
      }
    });
    const harness = '/test/e2e/socketScopeHarness.tsx';
    try {
      // Keep browser transport and close-code validation. Route only this probe
      // to the test server so Vite's own socket keeps its original destination.
      await page.addInitScript(port => {
        const BrowserWebSocket = window.WebSocket;
        window.WebSocket = class extends BrowserWebSocket {
          constructor(url: string | URL, protocols?: string | string[]) {
            const endpoint = new URL(url);
            if (endpoint.pathname === '/ws' && endpoint.searchParams.get('network') === 'socket-fixture-A') {
              endpoint.host = `127.0.0.1:${port}`;
            }
            super(endpoint, protocols);
          }
        };
      }, port);
      await page.goto('/test/e2e/owner-scope.html');
      await page.evaluate(async path => (await import(/* @vite-ignore */ path)).mount('browser'), harness);
      await expect(page.getByTestId('fixture-socket-messages')).toHaveText(
        'A:1:snapshot,A:1:first,A:1:snapshot,A:1:second,A:1:third', { timeout: 12_000 });
      expect(cursors).toEqual([null, '10']);
      expect(closeCodes).toEqual([4002]);
    } finally {
      await page.close();
      for (const peer of server.clients) peer.terminate();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });
}
