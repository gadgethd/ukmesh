import { forecastFlow } from './forecastFlow.js';

self.onmessage = ({ data }: MessageEvent<[Uint8Array, Uint8Array]>) => {
  const field = forecastFlow(data[0], data[1]);
  self.postMessage(field, { transfer: [field.buffer] });
};
