import { useEffect, useRef, useState } from 'react';
import type { Board } from '../firmware.js';
import { withConsole } from './console.mjs';
import * as account from './enrollment.js';
import { configureReporting, correctWifi, wifiError, emptyProfile, inspect, proveWithRadio, requireSetupBuild, validateProfile, verifySetup, verifyReporting,
  writeProfile, type Profile, type Radio } from './radio.js';
import { installSetup, readUpdates, updateRadio, verifyUpdate, type Updates, updateDecision } from './software.js';
import type { Progress } from './ota.mjs';
import { SetupError, wait } from './safety.mjs';
import type { guides } from './hardware/HardwareGuide.js';

export type Journey='home'|'remote'|'register'|'update'|'link'|'migrate';
export type Step='antenna'|'board'|'details'|'flash'|'boot'|'wifi'|'location'|'network'|'review'|'verify'|'correct'|'proof'|
  'password'|'report'|'reportCheck'|'waiting'|'done'|'connect'|'version'|'update'|'restart'|'linked';

export type WizardProps={initial?:Journey;owner?:string|null;onReturnToOwner?:()=>void;onBusyChange?:(busy:boolean)=>void};
type Guide=keyof typeof guides;
const progressNames={connect:'Connecting to the bootloader',layout:'Checking board and flash layout',write:'Writing firmware',
  readback:'Verifying the inactive application',activate:'Selecting the verified application'};
const serial=()=>window.top===window && window.isSecureContext && 'serial' in navigator && !!navigator.serial;
const clearSecrets=(p:Profile)=>({...p,adminPassword:'',confirmPassword:'',wifiPassword:''});

export function useSetup({initial='home',owner,onBusyChange}:WizardProps) {
  const [journey,setJourney]=useState(initial);
  const [step,setStep]=useState<Step>('antenna');
  const [board,choose]=useState<Board>();
  const [radio,setRadio]=useState<Radio>();
  const [profile,edit]=useState<Profile>({...emptyProfile,powerSaving:initial==='remote',wifi:initial!=='remote'});
  const [reporting,share]=useState(initial!=='remote');
  const [handle,name]=useState('');
  const [options,setOptions]=useState<account.Options>();
  const [optionsAttempt,reload]=useState(0);
  const [challenge,setChallenge]=useState<account.Challenge>();
  const [password,setPassword]=useState<account.Credentials>();
  const [lost,setLost]=useState(false);
  const [saved,save]=useState(false);
  const [confirmed,confirm]=useState(false);
  const [updates,setUpdates]=useState<Updates>();
  const [busy,working]=useState(false);
  const [error,fail]=useState('');
  const [recovery,setRecovery]=useState('');
  const [applied,markApplied]=useState(false);
  const [wifiDraft,draft]=useState({ssid:'',password:''});
  const [progress,report]=useState('');
  const [percent,setPercent]=useState<number>();
  const [demo,setDemo]=useState<Guide>();
  const task=useRef<AbortController|null>(null);
  const currentStep=useRef<HTMLHeadingElement>(null);
  const entered=useRef(false);
  const supported=serial();
  const newProfile=journey==='home'||journey==='remote';
  const proofOnly=journey==='link';
  const updating=journey==='update';
  const guest=options?.enabled && !options.owner;
  const canEnroll=!!(options?.enabled && (proofOnly || options.transport) &&
    (!owner||owner===options.owner) && (!proofOnly||options.owner) && (journey!=='migrate'||options.migration));

  const candidate=step==='network' && canEnroll && guest && reporting ? handle : '';
  const [checked,setChecked]=useState<{name:string;status:'available'|'taken'|'failed'}>();
  const [retryCount,retry]=useState(0);
  const valid=/^[a-z][a-z0-9-]{0,23}$/.test(candidate);
  const availability=!candidate?'skip':!valid?'invalid':checked?.name===candidate?checked.status:'checking';
  const handleReady=availability==='skip'||availability==='available';
  useEffect(()=>{
    setChecked(undefined);
    if (!valid) return;
    const controller=new AbortController();
    const timer=setTimeout(async()=>{
      try {
        await account.checkHandle(candidate,controller.signal);
        if (!controller.signal.aborted) setChecked({name:candidate,status:'available'});
      } catch (error) {
        if (!controller.signal.aborted) setChecked({name:candidate,status:
          error instanceof account.EnrollmentError && error.code===422?'taken':'failed'});
      }
    },500);
    return ()=>{clearTimeout(timer);controller.abort();};
  },[candidate,valid,retryCount]);

  useEffect(()=>{
    if (updating) return;
    const control=new AbortController();
    setOptions(undefined);
    account.options(control.signal).then(data=>{ if (!control.signal.aborted) setOptions(data); })
      .catch(()=>{ if(!control.signal.aborted) setOptions({enabled:false,owner:null,regions:[],transport:false,migration:false}); });
    return ()=>control.abort();
  },[optionsAttempt,updating]);
  useEffect(()=>{onBusyChange?.(busy);},[busy,onBusyChange]);
  useEffect(()=>()=>{task.current?.abort();},[]);
  useEffect(()=>{
    if (!busy && !password) return;
    function leaving(event:BeforeUnloadEvent) { event.preventDefault(); event.returnValue=true; }
    // The site shell navigates without unloading the document. Give the
    // owner the same chance to save their only copy before following a link.
    function followingLink(event:MouseEvent) {
      if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey ||
          !(event.target instanceof Element)) return;
      const link=event.target.closest('a[href]');
      if (!(link instanceof HTMLAnchorElement) || link.target==='_blank' || link.hasAttribute('download')
        || link.getAttribute('href')?.startsWith('#')) return;
      if (!window.confirm(password?'Leave this page and lose this copy of the password? Nobody can issue another.':
        'Setup is still in progress. Leaving now may interrupt the operation. Leave anyway?')) {
        event.preventDefault();
        event.stopPropagation();
      }
    }
    window.addEventListener('beforeunload',leaving);
    document.addEventListener('click',followingLink,true);
    return ()=>{
      window.removeEventListener('beforeunload',leaving);
      document.removeEventListener('click',followingLink,true);
    };
  },[busy,password]);
  useEffect(()=>{
    if (entered.current && currentStep.current) {
      const heading=currentStep.current;
      heading.focus({preventScroll:true});
      const box=heading.getBoundingClientRect();
      if (box.top<50 || box.bottom>window.innerHeight*.55) heading.scrollIntoView({block:'start'});
    }
    entered.current=true;
  },[step]);

  function go(next:Step) {
    fail('');setRecovery('');report('');setPercent(undefined);setDemo(undefined);
    setStep(next);
  }
  function select(kind:Journey) {
    if (task.current || password || step==='password') return;
    markApplied(false);draft({ssid:'',password:''});
    setJourney(kind);
    choose(undefined);setRadio(undefined);confirm(false);save(false);
    share(kind!=='remote');name('');setChallenge(undefined);setPassword(undefined);setLost(false);setUpdates(undefined);
    edit({...emptyProfile,powerSaving:kind==='remote',wifi:kind!=='remote'});
    go('antenna');
  }
  function fixNetwork() {
    draft({ssid:profile.ssid,password:''});
    confirm(false);
    go('correct');
  }
  function change(delta:Partial<Profile>) {
    edit(old=>({...old,...delta}));
    fail('');
    if (delta.wifi!==undefined) share(delta.wifi);
  }
  function connectTask(fn:(port:SerialPort,signal:AbortSignal)=>Promise<void>) {
    if (!supported) return;
    // Must be the first async operation in the click handler. Never reuse a
    // remembered port for a new approval or call getPorts to guess a target.
    void run(async signal=>{
      const port=await navigator.serial.requestPort();
      signal.throwIfAborted();
      await fn(port,signal);
    });
  }
  async function run(fn:(signal:AbortSignal)=>Promise<void>) {
    if (task.current) return;
    const control=task.current=new AbortController();
    working(true);report('');fail('');setPercent(undefined);setRecovery('');
    try { await fn(control.signal); }
    catch(error) {
      if (control.signal.aborted) return;
      if (error instanceof SetupError) {
        fail(board?.id==='heltec-wsl3'?error.message.replace(/PRG/g,'USER'):error.message);
        setRecovery(error.recovery??'');
      } else if (error instanceof DOMException && error.name==='NotFoundError') {
        fail('No port was selected. Select the repeater when you’re ready.');
      } else fail('The USB connection was interrupted. Close other serial tools, reconnect the original repeater and check it again.');
    } finally {
      if (task.current===control) task.current=null;
      if (!control.signal.aborted) {working(false);report('');setDemo(undefined);setPercent(undefined);}
    }
  }
  const flashProgress:Progress=(phase,value)=>{report(progressNames[phase]);setPercent(value);setDemo('writing');};
  const checkNetwork=()=>{
    if (!canEnroll) throw new SetupError('Signed registration is unavailable. Check your sign-in or use manual setup.');
    if (!proofOnly && !options!.regions.includes(profile.iata)) throw new SetupError('Choose the nearest reporting area.');
    if (guest && handle && !/^[a-z][a-z0-9-]{0,23}$/.test(handle)) throw new SetupError('Use up to 24 lowercase letters, numbers or hyphens. Start with a letter.');
  };
  async function finishReporting(port:SerialPort,signal:AbortSignal,device:Radio,id:string) {
    go('report');
    report('Checking Wi-Fi, time and repeater identity');
    let writing=false;
    try {
      await withConsole(port,cmd=>configureReporting(cmd,device,profile.iata,async()=>{
        report('Enabling signed reporting in slot 1');
        const activation=await account.activate(id,device.key,signal);
        if (!activation.active) throw new SetupError('The registration is saved. Reconnect to finish reporting.');
      },signal,()=>{writing=true;},report),8000,signal);
    } catch (error) {
      if (writing) go('reportCheck');
      throw error;
    }
    go('waiting');
  }

  function next() {
    fail('');
    try {
      switch(step) {
        case 'antenna': go(newProfile?'board':'connect');break;
        case 'board': if (board) go('details');break;
        case 'details': {
          const error=validateProfile({...profile,wifi:false,location:false});
          if (error) throw new SetupError(error);
          go('flash');break;
        }
        case 'flash':
          if (!board || !confirmed) return;
          connectTask(async(port,signal)=>{
            report('Checking the pinned MCRS firmware');
            try { await installSetup(port,board,flashProgress,signal); }
            catch(error) {
              if (error instanceof SetupError && error.recovery==='verify') go('boot');
              throw error;
            }
            go('boot');
            report('Waiting for the repeater to boot');
            setDemo('restarting');await wait(5000);
          });break;
        case 'boot':
        case 'connect':
          connectTask(async(port,signal)=>{
            report('Reading the model, firmware and repeater identity');
            const actual=await inspect(port,radio,signal);
            if (!updating) requireSetupBuild(actual,board);
            const pending=journey==='register' && options?.pending;
            if (pending && (pending.expires<=Date.now() || !await account.matchesPending(actual.key,pending.device))) {
              throw new SetupError('This browser has an unfinished registration. Connect the repeater you proved ownership of, or refresh after the claim expires.');
            }
            choose(actual.board);setRadio(actual);
            if (updating) {
              report('Checking for a compatible release');
              const snapshot=await readUpdates(signal);
              setUpdates(snapshot);go('version');
            } else if (pending) {
              change({iata:pending.iata});
              setChallenge({id:pending.id,username:pending.username,digest:'',expires:pending.expires});
              go('password');
            } else if (step==='boot') go(journey==='home'?'wifi':'location');
            else go(proofOnly?'proof':'network');
          });break;
        case 'wifi': {
          const error=validateProfile({...profile,location:false});
          if (error) throw new SetupError(error);
          go('location');break;
        }
        case 'location': {
          const error=validateProfile(profile);
          if (error) throw new SetupError(error);
          go(profile.wifi?'network':'review');break;
        }
        case 'network':
          if (!handleReady) return;
          if (reporting) checkNetwork();
          go(newProfile&&!applied?'review':reporting?'proof':'done');break;
        case 'correct': {
          if (!radio || !confirmed) return;
          const error=wifiError(wifiDraft.ssid,wifiDraft.password);
          if (error) throw new SetupError(error);
          connectTask(async(port,signal)=>{
            let writing=false;
            try {
              await withConsole(port,cmd=>correctWifi(cmd,radio,wifiDraft.ssid,wifiDraft.password,()=>{
                writing=true;
                report('Saving the corrected Wi-Fi settings');
              }),8000,signal);
            } finally {
              if (writing) {
                change({ssid:wifiDraft.ssid});
                draft({ssid:'',password:''});
                go('verify');
              }
            }
            report('Waiting for the repeater to restart');setDemo('restarting');await wait(5000);
          });break;
        }
        case 'review':
        case 'verify':
          if (!radio) return;
          connectTask(async(port,signal)=>{
            if (step==='review') {
              if (reporting) checkNetwork();
              report('Checking the original repeater');
              let writing=false;
              try {
                await withConsole(port,cmd=>writeProfile(cmd,radio,profile,label=>{writing=true;report(label);}),8000,signal);
              } catch (error) {
                if (writing) {
                  edit(clearSecrets);go('verify');
                }
                throw error;
              }
              edit(clearSecrets);go('verify');
              setDemo('restarting');report('Waiting for the repeater to restart');await wait(5000);
            }
            report('Checking saved settings'+(profile.wifi?', Wi-Fi and clock':''));
            signal.throwIfAborted();
            const actual=await verifySetup(port,radio,profile,signal,report);
            setRadio(actual);markApplied(true);
            go(reporting?'proof':'done');
          });break;
        case 'proof':
          if (!radio) return;
          checkNetwork();
          connectTask(async(port,signal)=>{
            report('Requesting a single-use challenge');
            const operation=proofOnly?'link':journey==='migrate'?'migrate':'register';
            let transaction=challenge;
            if (!transaction || transaction.expires<=Date.now()) {
              transaction=await account.start(radio.key,operation,profile.iata,options!.owner,handle,signal);
              setChallenge(transaction);
            }
            report('Verifying ownership over USB');
            const {signature,setupName}=await proveWithRadio(port,radio,transaction.digest,signal,applied?profile.name:undefined);
            const {id}=transaction;
            try {
              const result=await account.prove(id,signature,signal,setupName);
              if (result.linked || proofOnly) return go('linked');
              if (result.credentials) return go('password');
            } catch(error) {
              // The server might have committed before the response was lost.
              const state=await account.reporting(id,signal).catch(()=>undefined);
              if (!state?.proved) throw error;
              if (proofOnly) return go('linked');
              if (guest && !state.credentials) setLost(true);
              if (guest || state.credentials) return go('password');
            }
            if (guest) {setLost(true);return go('password');}
            await finishReporting(port,signal,radio,id);
          });break;
        case 'password':
          if (lost || !challenge) return;
          if (password) {
            if (saved && radio) connectTask(async(port,signal)=>{
              setPassword(undefined);
              await finishReporting(port,signal,radio,challenge.id);
            });
            return;
          }
          void run(async signal=>{
            report('Issuing your one-time password');
            try { setPassword(await account.credentials(challenge.id,signal)); }
            catch(error) {
              const state=await account.reporting(challenge.id,signal).catch(()=>undefined);
              if (!state?.credentials) setLost(true);
              throw error;
            }
          });break;
        case 'report':
          if (!radio || !challenge || proofOnly || (guest && !saved)) return;
          connectTask((port,signal)=>finishReporting(port,signal,radio,challenge.id));break;
        case 'reportCheck':
          if (!radio || !challenge) return;
          connectTask(async(port,signal)=>{
            report('Checking the saved reporting settings');
            await withConsole(port,cmd=>verifyReporting(cmd,radio,profile.iata,signal,report),8000,signal);
            go('waiting');
          });break;
        case 'version':
          if (updates?.catalog && radio && updateDecision(radio,updates)==='offer') go('update');
          break;
        case 'update':
          if (!radio || !updates?.catalog || !confirmed) return;
          connectTask(async(port,signal)=>{
            report('Checking the reviewed application');
            try { await updateRadio(port,radio,updates.catalog!,flashProgress,signal); }
            catch(error) {
              if (error instanceof SetupError && error.recovery==='verify') go('restart');
              throw error;
            }
            go('restart');report('Waiting for the new firmware');setDemo('restarting');await wait(5000);
          });break;
        case 'restart':
          if (!radio || !updates?.catalog) return;
          connectTask(async(port,signal)=>{
            report('Checking the new version, model and full identity');
            setRadio(await verifyUpdate(port,radio,updates.catalog!,signal));go('done');
          });break;
      }
    } catch(error) { fail(error instanceof SetupError?error.message:'Check the highlighted settings.'); }
  }
  function back() {
    const previous:Partial<Record<Step,Step>>={
      board:'antenna',details:'board',flash:'details',connect:'antenna',location:journey==='home'?'wifi':undefined,
      network:applied?undefined:newProfile?'location':'connect',correct:'verify',review:profile.wifi?'network':'location',
      proof:!challenge?(proofOnly?'connect':'network'):undefined,version:'connect',update:'version',
    };
    if (previous[step]) return ()=>{draft({ssid:'',password:''});confirm(false);go(previous[step]!);};
  }
  const guide:Guide=demo??(recovery==='reset'?'retry':({
    antenna:'antenna',board:'boards',details:'name',flash:'flash',boot:'retry',wifi:'wifi',location:'location',
    network:'network',review:'connect',verify:'retry',correct:'wifi',proof:'connect',password:'checked',report:'connect',reportCheck:'retry',
    waiting:'network',done:'complete',connect:'connect',version:'checked',update:'connect',restart:'retry',linked:'checked',
  } as const)[step]);
  return {journey,select,step,board,choose,radio,profile,change,reporting,share,handle,name,options,canEnroll,
    recheck:()=>reload(n=>n+1),reviewSlot:()=>go('report'),challenge,password,saved,save,lost,confirmed,confirm,availability,handleReady,retryHandle:()=>retry(n=>n+1),updates,
    wifiDraft,draft,fixNetwork,applied,error,progress,percent,busy,guide,currentStep,next,back:back(),newProfile,proofOnly,guest,updating,supported,recovery};
}
export type Wizard=ReturnType<typeof useSetup>;
