export const publicKeyPattern = /^[0-9a-f]{64}$/i;
const encoder = new TextEncoder();

export function serialText(value: string, min: number, max: number): boolean {
  const bytes = encoder.encode(value).length;
  return value === value.trim() && !/[\u0000-\u001f\u007f-\u009f\u2028\u2029\p{Surrogate}]/u.test(value)
    && bytes >= min && bytes <= max;
}

type ConsolePort = {
  open(options: { baudRate: number }): Promise<void>;
  close(): Promise<void>;
  readable: ReadableStream<Uint8Array> | null;
  writable: WritableStream<Uint8Array> | null;
};

type ReadReply = (line: string) => boolean;
export type McrsConsole = (command: string, match: ReadReply, step: string) => Promise<string>;

export async function withMcrsConsole<T>(port: ConsolePort, run: (command: McrsConsole) => Promise<T>): Promise<T> {
  await port.open({ baudRate: 115200 });
  try {
    if (!port.readable || !port.writable) throw new Error('The USB console is unavailable. Reconnect the repeater.');
    const reader = port.readable.getReader();
    const writer = port.writable.getWriter();
    try {
      const decoder = new TextDecoder();
      let buffer = '';
      const command: McrsConsole = async (message, match, step) => {
        if (!serialText(message, 1, 160)) throw new Error('A setting contains unsupported characters.');
        // A timeout invalidates the session. A late reply must never acknowledge the next command.
        const timeout = setTimeout(() => {
          void reader.cancel().catch(() => {});
          void writer.abort().catch(() => {});
        }, 8_000);
        try {
          await writer.write(encoder.encode(message + '\r'));
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });
            let end = buffer.search(/[\r\n]/);
            while (end >= 0) {
              const line = buffer.slice(0, end).trim();
              buffer = buffer.slice(end + 1);
              if (match(line)) return line;
              if (/^(?:-> )?(?:Err(?:or)?[,: -]|Unknown config:|Not supported$|CLI: denied)/i.test(line)) {
                throw new Error('Setting rejected');
              }
              end = buffer.search(/[\r\n]/);
            }
            if (buffer.length > 8192) break;
          }
        } catch {
          // Never include the firmware reply or command in an error. Both can contain secrets.
        } finally {
          clearTimeout(timeout);
        }
        throw new Error(`Could not finish ${step}. Check the cable and settings, then try again.`);
      };
      return await run(command);
    } finally {
      reader.releaseLock();
      writer.releaseLock();
    }
  } finally {
    await port.close().catch(() => {});
  }
}

export async function readPublicKey(command: McrsConsole): Promise<string> {
  // MeshCore-MQTT adds its console reply marker before the underlying CLI value.
  const line = await command('get public.key', line => /^(?:-> )?> [0-9a-f]{64}$/i.test(line), 'reading the repeater identity');
  return line.slice(-64).toUpperCase();
}

export async function checkDevice(command: McrsConsole, expectedKey: string) {
  if (await readPublicKey(command) !== expectedKey) throw new Error('This is a different repeater. Reconnect the original device.');
}

export const expectOk = (line: string) => /^OK(?:$| - )/.test(line);

export async function readWifiStatus(command: McrsConsole, expectedSsid?: string): Promise<boolean> {
  let connected = false;
  const reply = await command('wifi status', line => {
    if (line.startsWith('Connected to ')) {
      connected = !expectedSsid || line === 'Connected to ' + expectedSsid;
    }
    return line === 'Not connected' || line.startsWith('IP: ');
  }, 'checking Wi-Fi');
  const ip=/^IP: ((?:\d{1,3}\.){3}\d{1,3}),/.exec(reply)?.[1];
  return !!(connected && ip && ip!=='0.0.0.0' && ip.split('.').every(n=>Number(n)<=255));
}

export async function checkDevFirmware(command: McrsConsole, revision: string) {
  const reply = await command('version', line => line.startsWith('MCRS '), 'identifying the MCRS firmware');
  if (!reply.endsWith('+' + revision.slice(0, 8))) {
    throw new Error('This repeater needs the DEV firmware shown in the flasher before guided setup.');
  }
}

export async function signChallenge(command: McrsConsole, expectedKey: string, digest: string): Promise<string> {
  if (!/^[a-f0-9]{64}$/.test(digest)) throw new Error('The enrollment challenge is invalid. Start it again.');
  await checkDevice(command, expectedKey);
  const line = await command('mqtt enroll ' + digest, line => /^-> [0-9a-f]{128}$/i.test(line), 'signing the enrollment challenge');
  return line.slice(3);
}
