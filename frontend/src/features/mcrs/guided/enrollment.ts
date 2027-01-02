import { boundedResponseText } from '../../../utils/api.js';
import { fetchOwnerCsrfToken } from '../../owner/model.js';
import { SetupError } from './safety.mjs';

export type Operation='register'|'link'|'migrate';
export type Options={enabled:boolean;temporary?:boolean; transport:boolean; regions:string[];owner:string|null;migration:boolean;
  pending?:{id:string;username:string;iata:string;device:string;expires:number}};
export type Challenge={id:string;digest:string;username:string;expires:number};
export type Claim={username:string;credentials:boolean;linked:boolean};
export type Credentials={username:string;password:string};
export type Reporting={
  username:string; expiresAt?:string; proved:boolean; configured:boolean; credentials:boolean; state?:string;
  authenticated?:boolean; connected?:boolean; status?:boolean; received?:boolean;
};
export type Verification={
  state:'registered'|'probation'|'review'|'trusted'|'revoked'|'quarantined'; method:'none'|'password'|'device'; migration?:string|null; iata:string|null;
  registeredAt:string;expiresAt?:string|null;activatedAt:string|null;authenticatedAt:string|null;connected:boolean;lastStatusAt:string|null;
  firstRxAt:string|null;lastRxAt:string|null;trustedAt:string|null;nextCheck:string|null;
  assessedThrough:string|null;distinctReceptions:number;extended:boolean;
};
export class EnrollmentError extends SetupError {
  constructor(readonly code:number) {
    super(({
      400:'Check the reporting area and device details.',
      401:'Your sign-in has changed. Sign in to the original account and reconnect.',
      403:'The secure session changed. Reload the page and register the existing repeater.',
      404:'Signed registration is not available here. You can still use manual setup.',
      409:'The proof or ownership could not be confirmed. For a registered repeater, sign in to its original account.',
      410:'This secure session is no longer available. A password can only be issued once.',
      422:'That username is unavailable. Try another or let UK Mesh choose one.',
      429:'The registration limit has been reached. Wait before trying again.',
    } as Record<number,string>)[code] ?? 'UK Mesh could not confirm the request. Your repeater does not need to be flashed again.');
  }
}

async function request<T>(path:string,signal:AbortSignal,body?:object,headers:Record<string,string>={}):Promise<T> {
  signal.throwIfAborted();
  const timeout=new AbortController();
  const timer=setTimeout(()=>timeout.abort(),20000);
  const cancel=()=>timeout.abort();
  signal.addEventListener('abort',cancel,{once:true});
  try {
    if (body) {
      headers['Content-Type']='application/json';
      headers['X-CSRF-Token']=await fetchOwnerCsrfToken(timeout.signal);
    }
    const response=await fetch('/api/'+path,{method:body?'POST':'GET',headers,cache:'no-store',mode:'same-origin',
      redirect:'error',credentials:'same-origin',signal:timeout.signal,body:body?JSON.stringify(body):undefined});
    if (!response.ok) throw new EnrollmentError(response.status);
    return JSON.parse(await boundedResponseText(response,16_384)) as T;
  } catch(error) {
    if (error instanceof EnrollmentError) throw error;
    throw new EnrollmentError(503);
  } finally {
    clearTimeout(timer);
    signal.removeEventListener('abort',cancel);
  }
}

export async function options(signal:AbortSignal) {
  // The owner guard clears a stale session cookie when the last test expires.
  // Rediscover the available journeys once. Never replay a proof or delivery.
  try { return await request<Options>('device-enrollment/options',signal); }
  catch (error) {
    if (!(error instanceof EnrollmentError) || error.code!==401) throw error;
    return request<Options>('device-enrollment/options',signal);
  }
}
export async function matchesPending(publicKey:string,device:string) {
  const hash=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(publicKey.toUpperCase()));
  return Array.from(new Uint8Array(hash),b=>b.toString(16).padStart(2,'0')).join('')===device;
}
export async function checkHandle(handle:string,signal:AbortSignal) {
  const result=await request<{available:boolean}>('device-enrollment/availability',signal,{handle});
  if (result?.available!==true) throw new EnrollmentError(503);
}
export const start=(publicKey:string,operation:Operation,iata:string,expectedOwner:string|null,handle:string,signal:AbortSignal)=>
  request<Challenge>('device-enrollment/start',signal,{publicKey,operation,iata,expectedOwner,handle:expectedOwner?undefined:handle||undefined});
export const prove=(id:string,signature:string,signal:AbortSignal,setupName?:string)=>request<Claim>('device-enrollment/prove',signal,{id,signature,setupName});
export async function credentials(id:string,signal:AbortSignal) {
  const value=await request<Credentials>('device-enrollment/credentials',signal,{id});
  if (typeof value?.password!=='string'||!/^[\w-]{24}$/.test(value.password) ||
      typeof value.username!=='string'||!/^[a-z][a-z0-9-]{0,23}$/.test(value.username)) throw new EnrollmentError(503);
  return value;
}
export const activate=(id:string,publicKey:string,signal:AbortSignal)=>
  request<{active:boolean}>('device-enrollment/activate',signal,{id,publicKey,saved:true,confirm:true});
export const reporting=(id:string,signal:AbortSignal)=>request<Reporting>('device-enrollment/status',signal,undefined,{'X-Registration-Id':id});
export const verification=(key:string,signal:AbortSignal)=>request<Verification>('owner/observers/'+encodeURIComponent(key)+'/verification',signal);
