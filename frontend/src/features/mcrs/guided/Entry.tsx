import { lazy, Suspense } from 'react';
import type { WizardProps } from './useSetup.js';
import { hasGuidedFlasher } from '../guidedEnabled.js';

const Verification = typeof __UKMESH_GUIDED_MCRS__ !== 'undefined' && __UKMESH_GUIDED_MCRS__ ? lazy(()=>import('./OwnerVerification.js')) : null;

export function VerificationPanels({identities,generation}:{identities:string[];generation:number}) {
  if (!Verification || !hasGuidedFlasher()) return null;
  return <Suspense fallback={<p role="status">Loading verification…</p>}>
    {identities.map(identity=><Verification key={generation+'-'+identity} identity={identity} multiple={identities.length>1}/>)}
  </Suspense>;
}

const Flasher = typeof __UKMESH_GUIDED_MCRS__ !== 'undefined' && __UKMESH_GUIDED_MCRS__ ? lazy(()=>import('./GuidedFlasher.js')) : null;

export function GuidedEntry(props:WizardProps) {
  return Flasher?<Suspense fallback={<p role="status">Loading the repeater guide…</p>}><Flasher {...props}/></Suspense>:null;
}
