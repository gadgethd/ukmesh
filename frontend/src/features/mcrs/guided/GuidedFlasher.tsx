import { lazy, Suspense } from 'react';
import { Link, useNavigate } from 'react-router';
import { SitePageHeader } from '../../../pages/shared/SitePageHeader.js';
import { useSetup, type Step, type Wizard, type WizardProps } from './useSetup.js';
import { Password, Proof, Report, Waiting } from './Registration.js';
import { AccountChoice, BoardChoice, Details, LocationFields, Review, Secret, Tick, Wifi } from './Fields.js';
import { HardwareGuide } from './hardware/HardwareGuide.js';
import { setupBuild } from './radio.js';
import { updateDecision } from './software.js';
import pinned from './setup.json';
import notices from './notices.txt?url';
import '../mcrs-flash.css';
import './guided.css';

const LocationMap=lazy(()=>import('./LocationMap.js'));

const titles:Record<Step,string>={
  antenna:'Attach the antenna first',board:'Choose your board',details:'Name your repeater',
  flash:'Flash the firmware',boot:'Check the installed firmware',wifi:'Connect to Wi-Fi',location:'Choose a public location',
  correct:'Correct your Wi-Fi',network:'Report to UK Mesh',review:'Review your setup',verify:'Check your saved settings',proof:'Prove ownership',
  password:'Save your owner password',report:'Connect to UK Mesh',reportCheck:'Check the reporting settings',waiting:'Check reporting',done:'Setup complete',
  connect:'Connect your repeater',version:'Check your version',update:'Update the application',
  restart:'Verify the restart',linked:'Repeater linked',
};
const actions:Partial<Record<Step,string>>={
  antenna:'Antenna attached',board:'Continue',details:'Continue',flash:'Flash MCRS',boot:'Connect and check',wifi:'Continue',
  location:'Continue',network:'Continue',review:'Apply settings',verify:'Check again',correct:'Save Wi-Fi and restart',proof:'Prove ownership',
  password:'Get my password',report:'Retry connection',reportCheck:'Check slot 1',connect:'Connect by USB',version:'Review update',update:'Install update',restart:'Verify update',
};

function ProgressRail({w}:{w:Wizard}) {
  const stages:[string,Step[]][] = w.updating?
    [['Connect',['antenna','connect']],['Version',['version']],['Update',['update']],['Verify',['restart','done']]]:
    w.proofOnly?[['Connect',['antenna','connect']],['Ownership',['proof']],['Linked',['linked']]]:[
      ...(w.newProfile ? [
        ['Repeater',['antenna','board','details']],['Flash',['flash','boot']],
        ...(w.journey==='home'?[['Wi-Fi',['wifi']]]:[]),['Location',['location']],
      ] : [['Connect',['antenna','connect']]]) as [string,Step[]][],
      ...(w.profile.wifi?[['UK Mesh',['network']] as [string,Step[]]]:[]),
      ...(w.newProfile?[['Review',['review','verify','correct']] as [string,Step[]]]:[]),
      [w.reporting?'Verification':'Finish',['proof','password','report','reportCheck','waiting','done']],
    ];
  const current=stages.findIndex(([,steps])=>steps.includes(w.step));
  return <ol className="mcrs-steps guided-rail" aria-label="Repeater setup progress">
    {stages.map(([name],index)=><li key={name} aria-current={current===index?'step':undefined}
      data-complete={index<current?'true':undefined}><span>{name}</span></li>)}
  </ol>;
}

function UpdateInfo({w}:{w:Wizard}) {
  const radio=w.radio!;
  const updates=w.updates!;
  const state=updateDecision(radio,updates);
  return <>
    <dl className="guided-review">
      <div><dt>Detected board</dt><dd>{radio.board.name}</dd></div>
      <div><dt>Running</dt><dd><code>MCRS {radio.build}</code></dd></div>
      <div><dt>Latest stable release</dt><dd>{updates.latest?'MCRS '+updates.latest:'Unavailable'}</dd></div>
    </dl>
    {updates.stale&&<p className="guided-warning">The release check is out of date. {updates.checkedAt?'Last checked '+new Date(updates.checkedAt).toLocaleString('en-GB')+'.':'No verified snapshot is available.'}</p>}
    {state==='hold'?<><h3>Compatibility hold</h3><p>A newer version is available upstream. UK Mesh hasn’t qualified it for USB signing, broker certificate verification and this board’s storage layout. No changes were made.</p></>:
      state==='current'?<p>Your version is current or newer. No changes were made.</p>:
      state==='offer'?<p>A reviewed update to MCRS {updates.catalog?.version} is available for this model.</p>:
      <p>We couldn’t confirm an eligible update. You can disconnect your repeater and check again later.</p>}
  </>;
}

function Task({w}:{w:Wizard}) {
  switch(w.step) {
    case 'antenna': return <>
      {w.options?.temporary&&w.journey!=='remote'&&<p className="guided-warning"><strong>One-hour DEV test.</strong> New registrations and private reports are deleted an hour after USB proof. Your repeater keeps its settings.</p>}
      {w.options?.pending&&<p className="guided-warning">{w.journey==='register'?'Reconnect the same repeater to finish the first password delivery.':
        <>One registration is waiting for its first password delivery. <Link to="/flash?mode=register">Finish saving your password</Link> before continuing.</>}</p>}
      <p>Keep USB and battery power disconnected until the 868 MHz LoRa antenna is fitted. Choose the connector that matches your repeater in the guide.</p>
      <ol className="guided-checks">
        <li><strong>Check the fitting</strong><span>Use the threaded connector on the case or the small push-on socket on the board.</span></li>
        <li><strong>Have a USB data cable ready</strong><span>Close any serial monitors or other apps using the board.</span></li>
        <li><strong>{w.updating?'Keep your existing setup':w.proofOnly?'Link without changing settings':!w.newProfile?'Register without reflashing':'Check your backup'}</strong>
          <span>{w.updating?'Only a newer, reviewed application can be installed. Your settings and identity are preserved.':
            w.proofOnly?'USB signing confirms control of the repeater. Its reporting setup stays unchanged.':
            !w.newProfile?'You’ll need compatible MCRS firmware, a working Wi-Fi connection and a synchronised clock.':
            'Flashing replaces firmware. Save your current settings and identity before starting.'}</span></li>
      </ol>
    </>;
    case 'board': return <BoardChoice w={w}/>;
    case 'details': return <Details w={w}/>;
    case 'flash': return <>
      <dl className="guided-review">
        <div><dt>Board</dt><dd>{w.board?.name} · {w.board?.flashSize}</dd></div>
        <div><dt>Firmware</dt><dd><code>MCRS {setupBuild}</code></dd></div>
      </dl>
      <p>Connect USB, hold {w.board?.id==='heltec-wsl3'?'USER':'PRG'}, tap RST and release both. Choose the matching port when prompted.</p>
      <p className="guided-warning">This overwrites the current firmware. Old Wi-Fi or broker settings may still be active after restart until you apply the new profile.</p>
      <Tick checked={w.confirmed} set={w.confirm}>I checked the board model, attached the antenna and backed up anything I need.</Tick>
      <p className="guided-help"><a href={notices} target="_blank" rel="noreferrer">Software notices</a> · <a href={'/mcrs-firmware/'+pinned.revision+'/LICENSE.txt'} target="_blank" rel="noreferrer">Firmware licence</a></p>
    </>;
    case 'boot': return <p>Leave USB connected. Select the same repeater again to read its model, firmware and identity. If the board stays in download mode, tap RST once and wait five seconds.</p>;
    case 'wifi': return <Wifi w={w}/>;
    case 'location': return <LocationFields w={w}/>;
    case 'network': return <AccountChoice w={w}/>;
    case 'review': return <Review w={w}/>;
    case 'verify': return <p>Reconnect the original board to check the profile{w.profile.wifi?', Wi-Fi address and clock':''}. This check is read-only and will not flash or write settings.</p>;
    case 'correct': return <>
      <p>Only the saved Wi-Fi network and password will change. Use a different password from your admin password.</p>
      <label>Wi-Fi network name<input autoComplete="off" value={w.wifiDraft.ssid} onChange={e=>w.draft({...w.wifiDraft,ssid:e.target.value})}/></label>
      <Secret label="Wi-Fi password" value={w.wifiDraft.password} onChange={password=>w.draft({...w.wifiDraft,password})}/>
      <Tick checked={w.confirmed} set={w.confirm}>Replace the saved network, then restart and verify the settings.</Tick>
    </>;
    case 'proof': return <Proof w={w}/>;
    case 'password': return <Password w={w}/>;
    case 'report': return <Report w={w}/>;
    case 'reportCheck': return <p>The last write couldn’t be confirmed. Tap RST once, wait five seconds and reconnect this repeater. This check is read-only. Your ownership is already saved.</p>;
    case 'waiting': return <Waiting id={w.challenge!.id} migrating={w.journey==='migrate'}/>;
    case 'linked': return <p>The repeater is linked to <strong>{w.options?.owner}</strong>. Its firmware and settings are unchanged. Reporting is a separate choice.</p>;
    case 'done': return <p>{w.updating?'The running version, model and original identity match the verified update. Your saved settings were left untouched.':
      'Your repeater’s saved radio profile'+(w.profile.wifi?' and Wi-Fi connection have':' has')+' been checked. Reporting is off.'} You can disconnect USB.</p>;
    case 'connect': return <>
      <p>Leave the buttons alone. Connect the repeater by USB and choose its port to read the model, version and public identity.</p>
      <p>{w.updating?'We’ll check for a compatible application update. No settings or account details will be changed.':
        w.proofOnly?'This will only link a device to your current owner account. It won’t set up reporting.':
        'This step is read-only. You’ll review the account and reporting area before proving ownership.'}</p>
    </>;
    case 'version': return <UpdateInfo w={w}/>;
    case 'update': return <>
      <p>Update {w.radio?.board.name} to MCRS {w.updates?.catalog?.version}. Keep this board connected. The running application will be preserved.</p>
      <Tick checked={w.confirmed} set={w.confirm}>Install the verified update in the inactive application slot.</Tick>
    </>;
    case 'restart': return <p>Reconnect the original repeater. Only the running version, model and identity will be checked. The update will not be repeated.</p>;
  }
}

export default function GuidedFlasher(props:WizardProps) {
  const w=useSetup(props);
  const navigate=useNavigate();
  function select(kind:'home'|'remote'|'update') {
    if (w.busy || w.step==='password' || (!terminal && w.step!=='antenna' &&
      !window.confirm('Leave this setup and clear the details in this tab?'))) return;
    const target=kind==='home'?'/flash':'/flash?mode='+kind;
    if (props.initial===kind) w.select(kind);
    else navigate(target);
  }
  const inline=!!props.onReturnToOwner;
  const terminal=['done','linked','waiting'].includes(w.step);
  const usb=['connect','flash','boot','review','verify','correct','proof','report','reportCheck','update','restart'].includes(w.step);
  const noUpgrade=w.step==='version'&&updateDecision(w.radio!,w.updates!)!=='offer';
  const disabled=w.busy || (usb&&!w.supported) || (w.step==='board'&&!w.board) ||
    (['flash','update','correct'].includes(w.step)&&!w.confirmed) || (w.step==='password'&&(w.lost||!!w.password&&!w.saved)) ||
    (w.step==='connect'&&w.journey==='register'&&!w.options) || (w.step==='proof'&&!w.canEnroll) || (w.step==='network'&&w.reporting&&(!w.canEnroll||!w.handleReady));
  const heading=w.step==='done'&&w.updating?'Update verified':titles[w.step];
  const label=w.step==='password'&&w.password?'Connect to UK Mesh':w.step==='proof'&&w.proofOnly?'Verify and link':actions[w.step];
  const canStartOver=!w.busy&&!w.password&&w.step!=='password';
  return <div className={'mcrs-page guided-mcrs '+(inline?'mcrs-owner':'site-content')} data-step={w.step}>
    {!inline&&<SitePageHeader title="Become an observer" subtitle="Radio setup"/>}
    <header className="mcrs-header">
      <div>
        <h2>{w.proofOnly?'Link a repeater':w.updating?'Update a repeater':w.journey==='register'?'Register a repeater':w.journey==='migrate'?'Test signed reporting':'Set up a repeater'}</h2>
        <p>{w.proofOnly?'Verify ownership over USB without changing your repeater.':w.updating?'Check for a newer release and keep your settings.':
          !w.newProfile?'Connect a compatible MCRS repeater to UK Mesh over USB.':'Install MCRS on a Heltec board and configure it for the UK mesh.'}</p>
      </div>
      {canStartOver&&<nav aria-label="Other setup options" className="guided-links">
        {w.step!=='antenna'&& !inline&&<button type="button" onClick={()=>select('home')}>Start over</button>}
        {w.step==='antenna'&&w.newProfile&&<Link to="/flash?mode=register">Register existing repeater</Link>}
        {inline?<Link to="/flash">Set up a new repeater</Link>:<Link to="/flash?mode=manual">Manual setup</Link>}
      </nav>}
    </header>
    {!w.supported&&!terminal&&<p className="guided-warning guided-compatibility" role="status">
      <strong>USB setup needs a computer.</strong> Open this page in Chrome or Edge with Web Serial over HTTPS.
      {' '}<Link to="/flash?mode=manual">Use manual setup</Link> for an already configured observer.
    </p>}
    {!inline&&<nav className="guided-journeys" aria-label="Choose a repeater task">
      {(['home','remote','update'] as const).map((id,index)=><button type="button" key={id} aria-pressed={w.journey===id} disabled={w.busy||w.step==='password'} onClick={()=>{if (id!==w.journey) select(id);}}>
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <path d={['M3 10 12 3l9 7M5 9v12h5v-7h4v7h5V9','M2 20 11 4l5 9 2-3 5 10H2Zm5-9 4 2 2-3','M4 5v6h6M4 11a8 8 0 1 1 2 7M12 8v8m-3-3 3 3 3-3'][index]}/>
        </svg>
        {['Home repeater','Remote repeater','Update repeater'][index]}
      </button>)}
    </nav>}
    <ProgressRail w={w}/>
    <section className="mcrs-panel guided-layout" aria-labelledby="guided-task-title">
      <form className="guided-task" autoComplete="off" onSubmit={event=>{event.preventDefault();if (!disabled && !noUpgrade) w.next();}}>
        <h2 tabIndex={-1} id="guided-task-title" ref={w.currentStep}>{heading}</h2>
        <fieldset disabled={w.busy} className="mcrs-fields guided-fields">
          <Task w={w}/>
        </fieldset>
        <div className="guided-feedback">
          {w.busy&&<div role="status"><p>{w.progress||'Choose your repeater in the USB port dialog.'}</p>
            <progress aria-label="USB progress" max={100} value={w.percent}/>{w.percent!==undefined&&<span>{w.percent}%</span>}
          </div>}
          {w.error&&<p role="alert">{w.error}</p>}
          {w.step==='verify'&&w.recovery==='network'&&!w.busy&&<button type="button" className="site-btn site-btn--ghost" onClick={w.fixNetwork}>Correct Wi-Fi</button>}
          {w.step==='reportCheck'&&w.recovery==='profile'&&!w.busy&&<button type="button" className="site-btn site-btn--ghost" onClick={w.reviewSlot}>Review slot 1 again</button>}
          {w.recovery==='unsupported'&&<p><Link to="/flash?mode=manual">Manual setup</Link> · <Link to="/flash">Choose supported firmware</Link></p>}
        </div>
        <div className="mcrs-actions guided-actions">
          {w.back&&<button type="button" className="site-btn site-btn--ghost" onClick={w.back} disabled={w.busy}>Back</button>}
          {inline&&(terminal||w.step==='antenna')&&<Link className="site-btn site-btn--ghost" onClick={props.onReturnToOwner} to="/login">Back to my repeaters</Link>}
          {!terminal&&!noUpgrade&&!w.lost&&<button disabled={disabled} className="site-btn site-btn--primary" type="submit">{w.busy?'Working…':label}</button>}
          {(terminal||noUpgrade)&&!inline&&<Link className="site-btn site-btn--primary" to="/login">Owner portal</Link>}
          {(terminal||noUpgrade)&&!inline&&<button type="button" className="site-btn site-btn--ghost" onClick={()=>select('home')}>Set up another</button>}
        </div>
      </form>
      {w.step==='location'&&w.profile.location?<Suspense fallback={<p>Loading the UK map…</p>}>
        <LocationMap latitude={w.profile.latitude} longitude={w.profile.longitude} change={(latitude,longitude)=>w.change({latitude,longitude})}/>
      </Suspense>:<HardwareGuide guide={w.guide} board={w.board} onSelect={w.choose} iata={w.profile.iata}
        offline={!w.profile.wifi||!w.reporting} name={w.profile.name} display={w.radio?.display} version={w.radio?.build}/>}
    </section>
    {w.step==='antenna'&&!inline&&<p className="guided-already">Already an owner? <Link to="/login?view=link-repeater">Link a repeater without changing its settings</Link>.</p>}
  </div>;
}
