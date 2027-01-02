export class SetupError extends Error {
  constructor(message, recovery) {
    super(message);
    this.recovery = recovery;
  }
}
export const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
// Release IO0 before pulsing EN. A reset may remove the USB port.
export async function restart(port) {
  try {
    await port.setSignals({ dataTerminalReady: false, requestToSend: false });
    await port.setSignals({ requestToSend: true });
    await wait(200);
    await port.setSignals({ requestToSend: false });
  } catch {
    // The user can also tap RST and reconnect without reflashing.
  }
}
