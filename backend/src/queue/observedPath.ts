/** A flood appends hashes. Direct routing consumes a supplied route, and
 * therefore cannot be used to establish a physical adjacency. */
export function observedPath(
  route: number | null | undefined,
  path: readonly string[],
  count: number | null | undefined,
  width: number | null | undefined,
): boolean {
  if (route !== 0 && route !== 1) return false;
  if (width !== 2 && width !== 3) return false;
  if (!path.length || count !== path.length || path.length * width > 64) return false;
  return path.every(item => typeof item === 'string' && item.length === 2 * width && /^[a-fA-F0-9]+$/.test(item));
}
