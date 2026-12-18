import { useLayoutEffect, useRef, useState, type ReactNode } from 'react';

type Props = {
  className: 'owner-list' | 'owner-alerts' | 'owner-packets' | 'owner-neighbors__table-wrap';
  label: string;
  children: ReactNode;
};

/**
 * Owner panels share a fixed row height on desktop and grow on mobile. Only
 * create a tab stop where a keyboard user needs to scroll within the panel.
 * WebKit does not make these scroll containers keyboard accessible by default.
 */
export function OwnerReadingRegion({ className, label, children }: Props) {
  const region = useRef<HTMLDivElement>(null);
  const [scrollable, setScrollable] = useState(false);

  useLayoutEffect(() => {
    const element = region.current!;
    function measure() {
      setScrollable(element.scrollHeight > element.clientHeight || element.scrollWidth > element.clientWidth);
    }

    // Rows can wrap after a font loads or a new report arrives without
    // changing the size of the panel itself.
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    for (const child of element.children) observer.observe(child);
    measure();
    return () => observer.disconnect();
  }, [children]);

  return <div ref={region} className={className}
    role={scrollable ? 'region' : undefined}
    aria-label={scrollable ? label : undefined}
    tabIndex={scrollable ? 0 : undefined}>
    {children}
  </div>;
}
