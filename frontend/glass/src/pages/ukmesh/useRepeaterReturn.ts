import { useMemo, type MouseEvent } from 'react';
import { useLocation, useNavigationType } from 'react-router';
import { scopeKey, type PublicScope } from '../../utils/scope.js';
import type { DirectoryOrder } from './publicDirectory.js';

type Surface = 'home' | 'archive' | 'directory';
type Filter = { query: string; order?: DirectoryOrder; anchor?: number };

// Keep only the last selection for each search box in this document. History
// contains the public bookmark, never the text, even when a tab is duplicated.
const last: Partial<Record<Surface, { key: string; scope: string; filter: Filter }>> = {};

export function useRepeaterReturn(surface: Surface, scope: PublicScope) {
  const { key } = useLocation();
  const navigation = useNavigationType();
  const id = scopeKey(scope);
  const restored = useMemo(() => {
    const saved = last[surface];
    if (navigation === 'POP' && saved?.key === key && saved.scope === id) return saved.filter;
    return undefined;
  }, [surface, id, key, navigation]);

  function remember(filter: Filter, event?: MouseEvent) {
    if (event && (event.defaultPrevented || event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey)) {
      return false;
    }
    last[surface] = { key, scope: id, filter };
    return true;
  }
  return { key, navigation, restored, remember };
}
