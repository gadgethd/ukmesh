const assert = require("node:assert/strict");
const { once } = require("node:events");
const { createServer } = require("node:net");
const { test } = require("node:test");
const { setTimeout: sleep } = require("node:timers/promises");
const { listenerUrls, waitForListener } = require("./restore-mqtt.cjs");

const host = "127.0.0.1";

async function findPort() {
  const server = createServer();
  server.listen(0, host);
  await once(server, "listening");
  const { port } = server.address();
  await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  return port;
}

test("restore probes both configured listener transports", () => {
  assert.deepEqual(listenerUrls("listener 1883\nprotocol mqtt\nlistener 9001\nprotocol websockets\n"), [
    `mqtt://${host}:1883`, `ws://${host}:9001`,
  ]);
});

test("listener readiness tolerates a broker that has not bound its port yet", async t => {
  const port = await findPort();
  const server = createServer(socket => socket.end());
  t.after(() => new Promise(resolve => server.close(resolve)));
  const listening = sleep(65).then(async () => {
    server.listen(port, host);
    await once(server, "listening");
  });
  await Promise.all([listening, waitForListener(`ws://${host}:${port}`, { timeoutMs: 2000, intervalMs: 10 })]);
});

test("an unavailable listener fails the restore within the readiness budget", async () => {
  const port = await findPort();
  await assert.rejects(waitForListener(`mqtt://${host}:${port}`, { timeoutMs: 60, intervalMs: 10 }), {
    code: "RESTORE_MQTT_LISTENER_UNAVAILABLE",
  });
});
