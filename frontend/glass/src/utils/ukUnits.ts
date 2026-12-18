// The forecast and map APIs stay metric, including coordinates and polygon
// calculations. Convert unrounded values exactly once at the point of display.
const kmPerMile = 1.609344;

export function windMph(kmh: number | null | undefined) {
  return kmh == null ? kmh : Math.round(kmh / kmPerMile);
}

export function radiusMiles(km: number) {
  const miles = km / kmPerMile;
  return miles.toLocaleString('en-GB', { maximumFractionDigits: miles < 10 ? 1 : 0 }) + ' mi';
}
