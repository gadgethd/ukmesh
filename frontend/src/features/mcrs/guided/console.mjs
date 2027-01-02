import { SetupError, wait } from './safety.mjs';

import { serialText } from '../serial.js';
const encoder = new TextEncoder();

export function validText(value,min,max) {
  return typeof value==='string' && !/\p{Surrogate}/u.test(value) && serialText(value,min,max);
}

// esp-println can interleave binary defmt frames with the ASCII console.
// Strip the ff 00 prefix and the zero-terminated RZCOBS payload before UTF-8
// decoding. Both the prefix and the payload can span multiple USB packets.
function consoleDecoder() {
  const decoder = new TextDecoder();
  let marker = false;
  let frame = false;
  let payload = false;
  return bytes => {
    const text = [];
    for (const byte of bytes) {
      if (frame) {
        // The first frame after reset has an extra leading separator.
        if (byte !== 0) payload = true;
        else if (payload) frame = false;
        continue;
      }
      if (marker) {
        marker = false;
        if (byte === 0) {
          frame = true;
          payload = false;
          continue;
        }
        text.push(0xff);
      }
      if (byte === 0xff) marker = true;
      else text.push(byte);
    }
    return decoder.decode(Uint8Array.from(text), { stream: true });
  };
}

// Only non-secret, precisely formatted settings may use a getter to
// confirm a write after a missing echo. Never retry the write itself.
function canReadBack(message, {key, value}) {
  if (key === 'radio.rxgain') {
    return ['false','true'].includes(value) && message === 'set radio.rxgain ' + value;
  }
  if (key !== 'lat' && key !== 'lon') return false;
  if (value === '<null>') return message === 'unset ' + key;
  return typeof value === 'string' && /^-?\d{1,3}\.\d{6}$/.test(value)
    && Math.abs(Number(value)) <= (key === 'lat' ? 90 : 180) && message === 'set ' + key + ' ' + value;
}

// MCRS echoes are best effort. Only the read-only version probe can accept
// a complete, self-identifying reply without an echo. In particular an old
// OK or public key must never acknowledge a subsequent command.
export async function withConsole(port, run, timeoutMs = 8000, signal) {
  try {
    await port.open({ baudRate: 115200, bufferSize: 8192 });
  } catch {
    throw new SetupError('Cannot open the USB console. Close other serial tools, wait for the board to boot and reconnect.');
  }

  let reader, writer;
  const interrupt = () => {
    void reader?.cancel().catch(()=>{});
    void writer?.abort().catch(()=>{});
  };
  signal?.addEventListener('abort',interrupt,{once:true});
  try {
    if (!port.readable || !port.writable) throw new SetupError('USB console unavailable. Reconnect the board.');
    const info = port.getInfo?.();
    const nativeUSB = info?.usbVendorId === 0x303a && info.usbProductId === 0x1001;
    if (nativeUSB && port.setSignals) {
      // Leave the native ESP32-S3 USB Serial/JTAG reset lines inactive after
      // opening the Linux ACM port. Do not pulse reset on console reconnects.
      await port.setSignals({ dataTerminalReady: false, requestToSend: false }).catch(() => {});
      await wait(150);
    }
    reader = port.readable.getReader();
    writer = port.writable.getWriter();
    const decode = consoleDecoder();
    let failed = false;
    let pendingRead;

    async function command(message, matches, label, readback, preview = false) {
      signal?.throwIfAborted();
      if (failed || !validText(message, 1, 160) || (readback && !canReadBack(message, readback))) {
        throw new SetupError('Invalid USB command. Check your settings.');
      }
      const probe = message === 'version';
      const retryRead = !preview && (message.startsWith('get ') || message === 'clock');
      let retried = false;
      const request = encoder.encode(message + '\r');
      let received = false;
      let downloadMode = false;
      let retry;
      let buffer = '';
      let echoed = false;
      let checking = false;
      let expectedEcho = message;
      function stop() {
        failed = true;
        reader.cancel().catch(() => {});
        writer.abort().catch(() => {});
      }
      const deadline = setTimeout(stop, timeoutMs);
      // Optional OLED reads must never turn a missing status line into a
      // failed install. Keep the pending read for the next command instead
      // of discarding its first chunk. It still requires its own full echo.
      let endPreview;
      const cutoff = preview && new Promise(resolve => {
        endPreview = setTimeout(() => resolve(null), Math.min(850, timeoutMs / 2));
      });

      try {
        await writer.write(request);
        if (probe) {
          // The USB port can reappear before the CLI starts consuming input.
          // Use the same reader and deadline. Never retry settings writes.
          retry = setInterval(() => {
            if (!failed && writer.desiredSize > 0) writer.write(request).catch(stop);
          }, 1200);
        } else if (!preview && (readback || retryRead || message === 'board')) {
          // One read-only recovery for a lost echo. A write is never replayed.
          // If its ACK went missing we require a *new*, fully echoed getter
          // and the exact intended value, even if the original OK arrives late.
          retry = setTimeout(() => {
            if (failed || retried || writer.desiredSize <= 0) return;
            retried = true;
            if (readback) {
              checking = true;
              expectedEcho = 'get ' + readback.key;
            }
            echoed = false;
            buffer = '';
            writer.write(encoder.encode(expectedEcho + '\r')).catch(stop);
          }, 1800);
        }
        while (!failed) {
          pendingRead ??= reader.read();
          const chunk = await (preview ? Promise.race([pendingRead, cutoff]) : pendingRead);
          if (!chunk) return null;
          pendingRead = undefined;
          const { done, value } = chunk;
          if (done || failed) break;
          received = true;
          buffer += decode(value);
          if (probe && /waiting for download|DOWNLOAD\(USB\/UART/i.test(buffer)) downloadMode = true;
          const lines = buffer.split(/[\r\n]/);
          buffer = lines.pop();
          if (buffer.length > 8192) break;
          for (const line of lines) {
            if (probe) {
              if (/^MCRS \d+\.\d+\.\d+(?:[+-][\w.+-]+)?$/.test(line) && matches(line)) return line;
            }
            if (!echoed) {
              echoed = line === expectedEcho;
              continue;
            }
            if (checking && line === '> ' + readback.value) return line;
            if (!checking && !probe && matches(line)) return line;
            if (/^(?:Err(?:or)?\b|CLI:|Unknown config:|Not supported|No profile)/i.test(line)) {
              // A transient CLI rejection during boot can be retried once.
              // Discard the rest of this chunk and require the new command echo.
              if (retryRead && !retried) {
                retried = true;
                clearTimeout(retry);
                echoed = false;
                buffer = '';
                await wait(350);
                signal?.throwIfAborted();
                if (!failed) await writer.write(request);
                break;
              }
              if (retryRead) throw new SetupError('Could not read ' + label + '. Leave the repeater powered on and retry the check.');
              throw new SetupError('The repeater rejected ' + label + '. Check the settings and retry.');
            }
          }
        }
      } catch (error) {
        if (error instanceof SetupError) throw error;
      } finally {
        clearTimeout(endPreview);
        clearInterval(retry);
        clearTimeout(deadline);
      }
      failed = true;
      if (probe) {
        if (downloadMode) throw new SetupError('The board is still in download mode. Release PRG, tap RST once and reconnect. No need to flash again.', 'reset');
        throw new SetupError((received ? 'USB data arrived but no MCRS version was readable.' : 'The USB console opened but sent no data.') +
          ' Close other serial tools, unplug and reconnect USB, then select the repeater again.');
      }
      if (retryRead) throw new SetupError('No USB reply for ' + label + '. Leave the repeater powered on and retry the check.');
      throw new SetupError('No reply for ' + label + '. Tap RST once, wait five seconds and reconnect.', 'reset');
    }

    async function send(message, matches, label, readback, preview) {
      const reply = await command(message, matches, label, readback, preview);
      // Allow the ESP32-S3 to drain its small USB FIFO before the next echo.
      if (nativeUSB) await wait(/^(set |unset |reapply )/.test(message) ? 100 : 35);
      return reply;
    }
    const peek = (message, matches) => {
      if (message !== 'get name' && message !== 'status') throw new SetupError('Invalid preview request.');
      return send(message, matches, 'the screen preview', undefined, true).catch(() => null);
    };
    return await run((message, matches, label, readback) => send(message, matches, label, readback), peek);
  } finally {
    // Releasing a reader rejects any pending read from an optional preview.
    // A raced read already has a rejection handler.
    signal?.removeEventListener('abort',interrupt);
    reader?.releaseLock();
    writer?.releaseLock();
    await port.close().catch(() => {});
  }
}
