import { useEffect, useState } from 'react';
import { Link } from 'react-router';

const utc = new Intl.DateTimeFormat('en-GB', {
  day:'numeric', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit', second:'2-digit', timeZone:'UTC',
});

export function RegistrationDeadline({ at }: { at:string }) {
  return <time dateTime={at}>{utc.format(new Date(at))} UTC</time>;
}

// The short-lived setup transaction can end before the observer expires.
// Update both open views at the original deadline even if polling has stopped.
export function useRegistrationExpired(expiresAt?:string|null) {
  const deadline = expiresAt ? Date.parse(expiresAt) : NaN;
  const [elapsed, setElapsed] = useState<number>();
  useEffect(() => {
    if (!Number.isFinite(deadline)) return;
    let timer:ReturnType<typeof setTimeout>;
    const check = () => {
      clearTimeout(timer);
      const left = deadline - Date.now();
      if (left <= 0) setElapsed(deadline);
      else timer = setTimeout(check, Math.min(left, 3_600_000));
    };
    check();
    document.addEventListener('visibilitychange',check);
    return () => { clearTimeout(timer); document.removeEventListener('visibilitychange',check); };
  },[deadline]);
  return elapsed === deadline || deadline <= Date.now();
}

export function ExpiredRegistration() {
  return <p className="prose-note" role="status">This one-hour DEV registration has expired.{' '}
    <Link reloadDocument to="/flash?mode=register">Register the repeater again</Link> to start a new test.</p>;
}
