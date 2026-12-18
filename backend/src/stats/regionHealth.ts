export { countryFromLatLon } from './international.js';

export function computeRegionHealth(input: {
  activeObservers: number;
  observers: number;
  packets24h: number;
  lastPacketAt: string | null;
}, nowMs = Date.now()): { score: number; status: 'healthy' | 'watch' | 'poor'; factors: Record<string, number> } {
  const parsedLastPacket = input.lastPacketAt ? Date.parse(input.lastPacketAt) : Number.NaN;
  const ageMinutes = Number.isFinite(parsedLastPacket) ? Math.max(0, (nowMs - parsedLastPacket) / 60_000) : Number.POSITIVE_INFINITY;
  const freshness = ageMinutes <= 5 ? 100 : ageMinutes >= 60 ? 0 : Math.round(100 * (1 - ((ageMinutes - 5) / 55)));
  const observerAvailability = input.activeObservers <= 0 ? 0 : input.activeObservers === 1 ? 60 : 100;
  const traffic = Math.min(100, Math.round((Math.log10(Math.max(0, input.packets24h) + 1) / 4) * 100));
  const observerDiversity = Math.min(100, Math.round((input.observers / 3) * 100));
  const score = Math.round(freshness * 0.4 + observerAvailability * 0.3 + traffic * 0.2 + observerDiversity * 0.1);
  return {
    score,
    status: score >= 75 ? 'healthy' : score >= 45 ? 'watch' : 'poor',
    factors: { freshness, observerAvailability, traffic, observerDiversity },
  };
}
