// The probe runs in the restored broker's isolated network namespace.
const { randomUUID } = require("node:crypto");
const fs = require("node:fs");
const { createConnection } = require("node:net");
const { setTimeout: sleep } = require("node:timers/promises");

function listenerUrls(config) {
  const listeners = [];
  for (const line of config.split(/\r?\n/)) {
    const [key, value] = line.trim().split(/\s+/);
    if (key === "listener") listeners.push({ port: Number(value), protocol: "mqtt" });
    if (key === "protocol" && listeners.length) listeners.at(-1).protocol = value;
  }
  if (!listeners.length) listeners.push({ port: 1883, protocol: "mqtt" });
  return listeners.map(({ port, protocol }) => {
    if (!Number.isInteger(port) || port < 1 || port > 65535 ||
        !["mqtt", "websockets"].includes(protocol)) throw Error("Unsupported restored MQTT listener");
    return (protocol === "websockets" ? "ws" : "mqtt") + "://127.0.0.1:" + port;
  });
}

async function waitForListener(url, { timeoutMs = 5000, intervalMs = 100 } = {}) {
  const { hostname: host, port } = new URL(url);
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    try {
      await new Promise((resolve, reject) => {
        const socket = createConnection({ host, port: Number(port) });
        socket.once("error", reject);
        socket.once("connect", () => {
          socket.destroy();
          resolve();
        });
        socket.setTimeout(Math.max(1, Math.ceil(deadline - performance.now())), () => {
          socket.destroy(new Error("MQTT listener connection timed out"));
        });
      });
      return;
    } catch (error) {
      if (error.code !== "ECONNREFUSED") break;
    }
    await sleep(Math.min(intervalMs, Math.max(0, deadline - performance.now())));
  }
  throw Object.assign(Error("MQTT listener did not become ready"), { code: "RESTORE_MQTT_LISTENER_UNAVAILABLE" });
}

async function probe(url, username, password) {
  await waitForListener(url);
  const mqtt = require("mqtt");
  const nonce = randomUUID();
  const topic = "restore-drill/" + username;
  const client = mqtt.connect(url, { username, password, protocolVersion: 5,
    reconnectPeriod: 0, connectTimeout: 5000, manualConnect: true });
  try {
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(Error("MQTT round trip timed out")), 10000);
      client.once("error", reject);
      client.once("connect", async () => {
        try {
          const [grant] = await client.subscribeAsync(topic, { qos: 1 });
          if (grant?.qos !== 1) throw Error("MQTT subscription refused");
          const receipt = new Promise(done => client.on("message", (receivedTopic, message) => {
            if (receivedTopic === topic && message.toString() === nonce) done();
          }));
          await Promise.all([client.publishAsync(topic, nonce, { qos: 1 }), receipt]);
          resolve();
        } catch (error) {
          reject(error);
        }
      });
      client.once("end", () => clearTimeout(timeout));
      client.connect();
    });
  } finally {
    await client.endAsync(true);
  }
}

if (require.main === module) {
  const config = fs.readFileSync(0, "utf8");
  const listeners = listenerUrls(config);
  Promise.allSettled(listeners.map(url => probe(url, process.env.DRILL_USERNAME, process.env.DRILL_PASSWORD)))
    .then(results => results.forEach((result, index) => {
      if (result.status === "fulfilled") return;
      const transport = listeners[index].startsWith("ws:") ? "WebSockets" : "MQTT TCP";
      const code = result.reason?.code;
      let detail = "authenticated QoS 1 exchange failed";
      if (code === "RESTORE_MQTT_LISTENER_UNAVAILABLE") detail = "listener did not become ready";
      if (code === 0x86 || code === 0x87) detail = "credentials or topic access rejected";
      console.error(`Restored broker ${transport} ${detail}`);
      process.exitCode = 1;
    }));
}
module.exports = { listenerUrls, probe, waitForListener };
