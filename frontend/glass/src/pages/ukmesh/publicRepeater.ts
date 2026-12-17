/** The public pages show repeaters, with an extra name check for stations
 * that may be observers. Never fetch or expose the observer roster here. */
export function isPublicRepeater(site: {role?: number | null; name?: string | null}): boolean {
  return site.role===2 && !/🚫|observer|replay|(?:^|[\W_])obs(?:[\W_]|$)|mqtt|private|hidden|estimate|archive/i.test(site.name??'');
}
