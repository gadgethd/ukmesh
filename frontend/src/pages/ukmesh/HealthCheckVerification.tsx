import { useEffect, useRef, useState } from 'react';

type Turnstile = {
  render: (container: Element, options: {
    sitekey: string;
    size: 'compact';
    callback: (token: string) => void;
    'error-callback': () => void;
  }) => string;
  remove: (id: string) => void;
  reset: (id: string) => void;
};

export function HealthCheckVerification({ siteKey, onVerified }: { siteKey: string; onVerified: () => void }) {
  const container = useRef<HTMLDivElement>(null);
  const callback = useRef(onVerified);
  callback.current = onVerified;
  const [error, setError] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    const script = document.createElement('script');
    script.src = 'https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit';
    script.async = true;
    let widget: string | undefined;
    let turnstile: Turnstile | undefined;
    script.onerror = () => setError(true);
    script.onload = () => {
      turnstile = (window as Window & { turnstile?: Turnstile }).turnstile;
      if (!turnstile || !container.current) { setError(true); return; }
      widget = turnstile.render(container.current, {
        sitekey: siteKey,
        size: 'compact',
        callback: async token => {
          try {
            const response = await fetch('/api/health-check/verify-turnstile', {
              method: 'POST', headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ token }), signal,
            });
            if (!response.ok) throw new Error('Verification was rejected');
            if (!signal.aborted) callback.current();
          } catch {
            if (signal.aborted) return;
            setError(true);
            if (widget) turnstile?.reset(widget);
          }
        },
        'error-callback': () => setError(true),
      });
    };
    document.head.appendChild(script);
    return () => {
      controller.abort();
      if (widget) turnstile?.remove(widget);
      script.remove();
    };
  }, [siteKey]);

  return <div><div ref={container} />{error && <p role="alert">Verification couldn’t be completed. Try again.</p>}</div>;
}
