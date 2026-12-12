export function countryFromLatLon(lat: number, lon: number): string | null {
  // Ordered smallest/most-specific first to reduce overlap ambiguity
  if (lat >= 50.75 && lat <= 53.60 && lon >= 3.35 && lon <= 7.22) return 'Netherlands';
  if (lat >= 49.50 && lat <= 51.51 && lon >= 2.54 && lon <= 6.41) return 'Belgium';
  if (lat >= 47.27 && lat <= 55.07 && lon >= 5.87 && lon <= 15.04) return 'Germany';
  if (lat >= 54.56 && lat <= 57.75 && lon >= 8.07 && lon <= 15.20) return 'Denmark';
  if (lat >= 51.44 && lat <= 55.39 && lon >= -10.48 && lon <= -5.34) return 'Ireland';
  if (lat >= 41.33 && lat <= 51.12 && lon >= -5.14 && lon <= 9.56) return 'France';
  if (lat >= 35.92 && lat <= 43.79 && lon >= -9.30 && lon <= 4.29) return 'Spain';
  if (lat >= 36.62 && lat <= 47.10 && lon >= 6.61 && lon <= 18.52) return 'Italy';
  if (lat >= 55.34 && lat <= 69.06 && lon >= 11.12 && lon <= 24.17) return 'Sweden';
  if (lat >= 57.98 && lat <= 71.19 && lon >= 4.50 && lon <= 31.10) return 'Norway';
  if (lat >= 59.81 && lat <= 70.09 && lon >= 19.09 && lon <= 31.59) return 'Finland';
  if (lat >= 46.37 && lat <= 54.84 && lon >= 14.12 && lon <= 24.15) return 'Poland';
  return null;
}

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
