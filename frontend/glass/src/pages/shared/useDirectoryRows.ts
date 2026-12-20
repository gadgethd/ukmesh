import { useLayoutEffect, useRef, useState } from 'react';

// On desktop the list has a fixed slot between the controls and the pager.
// Fit whole rows in it. On mobile the list grows with its content, so use
// a fixed page size instead of feeding that height back into the layout.
export function useDirectoryRows(minimum = 1) {
  const list = useRef<HTMLDivElement>(null);
  const [perPage, resize] = useState(12);
  useLayoutEffect(() => {
    const slot = list.current;
    if (!slot) return;
    const measure = () => {
      const rowHeight = parseFloat(getComputedStyle(slot).getPropertyValue('--row-height'));
      resize(rowHeight > 0 ? Math.max(minimum, Math.floor(slot.clientHeight / rowHeight)) : 12);
    };
    const observer = new ResizeObserver(measure);
    observer.observe(slot);
    measure();
    return () => observer.disconnect();
  }, [minimum]);
  return { list, perPage };
}
