type SerialPort = {
  open(options: { baudRate: number }): Promise<void>;
  close(): Promise<void>;
  readable: ReadableStream<Uint8Array>;
  writable: WritableStream<Uint8Array>;
};
type ObserverSerial = { requestPort(): Promise<SerialPort> };

export const observerSerial = () => (navigator as Navigator & { serial?: ObserverSerial }).serial;

export async function signWithObserver(digest: string) {
  const serial = observerSerial();
  if (!serial || !/^[a-f0-9]{64}$/.test(digest)) throw new Error('Serial enrollment is unavailable.');
  const port = await serial.requestPort();
  await port.open({ baudRate: 115200 });
  try {
    if (!port.readable || !port.writable) throw new Error('USB serial is unavailable.');
    const reader = port.readable.getReader();
    const writer = port.writable.getWriter();
    const timeout = setTimeout(() => { void reader.cancel().catch(() => {}); }, 12000);
    try {
      const decoder = new TextDecoder();
      await writer.write(new TextEncoder().encode('mqtt enroll ' + digest + '\r'));
      let reply = '';
      while (reply.length < 8192) {
        const { done, value } = await reader.read();
        if (done) break;
        reply += decoder.decode(value, { stream: true });
        const matched = reply.match(/->\s*([0-9a-f]{128})[\r\n]/i);
        if (matched) return matched[1];
      }
      throw new Error('No signature received. Check the firmware version and try the serial console instructions.');
    } finally {
      clearTimeout(timeout);
      reader.releaseLock();
      writer.releaseLock();
    }
  } finally { await port.close(); }
}
