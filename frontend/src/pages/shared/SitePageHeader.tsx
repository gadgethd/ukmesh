import type { ReactNode } from 'react';
import { createPortal } from 'react-dom';
import { useOutletContext } from 'react-router';

export function SitePageHeader({ title, subtitle, children }: {
  title: string;
  subtitle?: string;
  children?: ReactNode;
}) {
  const slot = useOutletContext<HTMLDivElement | null>();
  if (!slot) return null;

  return createPortal(<>
    <div className="site-header__page-title">
      <h1>{title}</h1>
      {subtitle && <span>{subtitle}</span>}
    </div>
    {children && <div className="site-header__page-actions">{children}</div>}
  </>, slot);
}
