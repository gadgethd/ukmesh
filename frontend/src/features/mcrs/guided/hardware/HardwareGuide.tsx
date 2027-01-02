import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { boards, type Board } from '../../firmware.js';
import { scene, symbols } from './art.mjs';
import { displayRows, type Display } from './oled.mjs';
import type { Studio } from './studio.mjs';
import './hardware.css';

export const guides = {
  antenna: ['type','snap'], boards: ['models'], name: ['repeater'], flash: ['cable','keys','picker'],
  connect: ['cable','picker'], retry: ['reset','picker'], writing: ['writing'], restarting: ['restart'],
  checked: ['detected'], wifi: ['wifi'], location: ['location'], network: ['mqtt'], complete: ['done'],
} as const;
type Mode = (typeof guides)[keyof typeof guides][number];
type Props = {
  guide:keyof typeof guides; board?:Board; onSelect?:(board:Board)=>void;
  iata?:string; offline?:boolean; display?:Display; version?:string; name?:string;
};

function instructions(mode:Mode, board?:Board, offline=false): [string,string,string] {
  const stick=board?.id==='heltec-wsl3';
  const key=stick?'USER':'PRG';
  switch(mode) {
    case 'type': return ['Threaded','Screw the antenna into place','With power off, turn the collar gently until it feels snug. Fit the antenna before plugging in USB.'];
    case 'snap': return ['Clip-on','Connect the antenna lead','With power off, line up the plug over the LoRa socket and press straight down. Keep the lead clear of the buttons.'];
    case 'models': return ['Boards','Check the model on the board','The stick has no display. Both V3 boards have 8 MB of flash, so check the printed model carefully.'];
    case 'repeater': return ['Name','Your repeater on the mesh','Other people will see this name. Leave out private details such as a street address.'];
    case 'cable': return ['USB','Connect a USB-C data cable',stick?'Face the metal cover towards you with USB on the left. This board has no display.':'Use a cable that carries data. A charging-only cable won’t show a serial port.'];
    case 'keys': return ['Buttons','Hold '+key+', tap RST, then release '+key,stick?'Press in from the sides. Keep USER pressed until you’ve released RST.':'Press the two buttons on the front. Release RST first, then PRG.'];
    case 'picker': return ['Port','Choose the USB port',board ? 'Select '+(board.id==='heltec-v4'?'USB JTAG/serial':'CP210x')+' in the browser’s port chooser. The name may vary.' : 'Look for USB JTAG/serial on V4 or CP210x on either V3. Close any other serial tools.'];
    case 'reset': return ['Reset','Tap RST once','Release '+key+' and tap the lower '+(stick?'side ':'')+'button. Wait five seconds before reconnecting.'];
    case 'writing': return ['Writing','Keep the cable connected','Leave the buttons alone until the write and integrity checks have finished.'];
    case 'restart': return ['Restart','Wait for the repeater to boot','The display may turn off and the USB port may disappear briefly.'];
    case 'wifi': return ['Wi-Fi',offline?'Running without Wi-Fi':'Use a 2.4 GHz network',offline?'Your repeater can still relay radio packets without an internet connection.':'Internet access lets the repeater set its clock and securely report to UK Mesh.'];
    case 'location': return ['Location','Choose what to share','A location is optional. You can position a public pin near the repeater without giving its precise address.'];
    case 'mqtt': return ['UK Mesh',offline?'Reporting off':'Reporting to UK Mesh',offline?'This setup won’t configure a reporting connection.':'Select the reporting area nearest to the repeater. This is separate from your radio routing region.'];
    case 'done': return ['Complete',stick?'Wireless Stick Lite V3':'Repeater display',stick?'This model has no display. Check its connection in the owner portal.':'Tap PRG briefly to wake the display. Its packet counters describe radio activity only.'];
    default: return ['USB',board?.name ?? 'Repeater connected','Keep this repeater connected. You’ll choose the port again before any settings are written.'];
  }
}

// Resolve actual computed colours (including the website's contrast override)
// for the canvas and the 3D lights. The vector layer uses the same CSS tokens.
function palette(root:HTMLElement) {
  const color=(name:string)=>getComputedStyle(root.querySelector('[data-colour="'+name+'"]')!).color;
  return { accent:color('accent'), base:color('base'), text:color('text'), font:getComputedStyle(root).fontFamily };
}

export function HardwareGuide({guide,board,onSelect,display,version='',name,iata='',offline=false}:Props) {
  const root=useRef<HTMLElement>(null);
  const canvas=useRef<HTMLCanvasElement>(null);
  const studio=useRef<Studio|null>(null);
  const media=useMemo(()=>matchMedia('(prefers-reduced-motion: reduce)'),[]);
  const motionRestricted=()=>media.matches||document.documentElement.hasAttribute('data-motion-paused');
  const [paused,pause]=useState(motionRestricted);
  const [hidden,hide]=useState(document.hidden);
  const [frame,setFrame]=useState({guide,index:0,replay:0});
  const [model,showModel]=useState(false);
  const [fallbackId,restoreSvg]=useState(0);
  const list=guides[guide];
  const index=frame.guide===guide ? frame.index : 0;
  const mode=list[index]!;
  const [title,caption,hint]=instructions(mode,board,offline);
  const selectable=list.length>1;
  const stopped=paused||hidden;
  const pixels=useMemo(()=>display && board && board.id!=='heltec-wsl3' && mode!=='restart' &&
    mode!=='keys' && mode!=='reset' && mode!=='writing' ? displayRows(display,version) : '',[display,board,mode,version]);
  const alreadyFlashed=guide!=='flash';
  const svg=useMemo(()=>({__html:'<defs>'+symbols+'</defs>'+scene(mode,board?.id,iata,offline,!!pixels,alreadyFlashed)}),
    [mode,board,iata,offline,pixels,alreadyFlashed]);

  const current=useRef({ mode,board,pixels });
  function draw(transition=false) {
    const active=current.current;
    studio.current?.show(active.mode,active.board?.id ?? 'heltec-v4',active.pixels,transition);
  }
  useEffect(()=>{
    const onMotion=()=>pause(motionRestricted());
    window.addEventListener('ukmesh-motion',onMotion);
    const onVisibility=()=>hide(document.hidden);
    media.addEventListener('change',onMotion);
    document.addEventListener('visibilitychange',onVisibility);
    return ()=>{
      media.removeEventListener('change',onMotion);
      window.removeEventListener('ukmesh-motion',onMotion);
      document.removeEventListener('visibilitychange',onVisibility);
    };
  },[media]);
  useEffect(()=>{
    const viewer=canvas.current!;
    const el=root.current!;
    let disposed=false;
    function fallback() {
      studio.current?.dispose();
      studio.current=null;
      if (!disposed) { showModel(false); restoreSvg(i=>i+1); }
    }
    let last='';
    async function init() {
      const context=viewer.getContext('webgl2',{alpha:true,antialias:true,powerPreference:'low-power'});
      if (!context) return;
      const [{createStudio}]=await Promise.all([import('./studio.mjs'),document.fonts.ready]);
      if (disposed || context.isContextLost()) return;
      const theme=palette(el);
      if (studio.current && last===JSON.stringify(theme)) return;
      last=JSON.stringify(theme);
      studio.current?.dispose();
      studio.current=createStudio(viewer,context,el,theme);
      draw();
      showModel(true);
    }
    const applyTheme=()=>{ void init().catch(fallback); };
    const contrast=matchMedia('(prefers-contrast: more)');
    contrast.addEventListener('change',applyTheme);
    const observer=new MutationObserver(applyTheme);
    observer.observe(document.documentElement,{attributes:true});
    viewer.addEventListener('webglcontextlost',fallback);
    viewer.addEventListener('webglcontextrestored',applyTheme);
    applyTheme();
    return ()=>{
      disposed=true;
      observer.disconnect();
      contrast.removeEventListener('change',applyTheme);
      viewer.removeEventListener('webglcontextlost',fallback);
      viewer.removeEventListener('webglcontextrestored',applyTheme);
      fallback();
    };
  },[]);
  useLayoutEffect(()=>{
    const transition=current.current.mode!==mode && selectable && !paused;
    current.current={ mode,board,pixels };
    root.current?.querySelector('.oled-name')?.setAttribute('d',pixels);
    draw(transition);
  },[svg,frame.replay,mode,board,pixels,selectable,fallbackId]);
  useLayoutEffect(()=>{
    const tag=root.current?.querySelector<SVGTextElement>('.name-tag');
    if (tag) {
      tag.textContent=name||'Your repeater';
      tag.setAttribute('font-size','20');
      tag.setAttribute('font-size',String(Math.min(20,4400/Math.max(1,tag.getComputedTextLength()))));
    }
  },[name,svg,fallbackId]);
  useEffect(()=>{studio.current?.refresh();},[stopped]);
  function select(i:number,replay=false) {
    setFrame({guide,index:i,replay:frame.replay+Number(replay)});
  }
  return <aside className={'guided-hardware'+(model?' has-model':'')} ref={root}
    data-scene={mode} data-paused={stopped} data-animated={selectable&&!(paused&&motionRestricted())}
    data-display={pixels?'status':mode==='cable'&&!alreadyFlashed?'factory':'off'} aria-label="Hardware guide">
    <div className="hardware-tools">
      {selectable?<div className="hardware-tabs" role="group" aria-label="Illustration step">
        {list.map((item,i)=><button type="button" key={item} aria-pressed={i===index}
          onClick={()=>select(i,true)}>{instructions(item,board)[0]}</button>)}
      </div>:<strong>{title}</strong>}
      {selectable&&<div className="hardware-play">
        <button type="button" aria-label={paused?'Play animation':'Pause animation'} title={paused?'Play':'Pause'} onClick={()=>pause(!paused)}>
          <svg viewBox="0 0 24 24" aria-hidden="true"><path d={paused?'M7 4v16l13-8Z':'M5 4h5v16H5zM14 4h5v16h-5z'} fill="currentColor"/></svg>
        </button>
        <button type="button" aria-label="Replay this step" title="Replay" onClick={()=>{select(index,true);pause(false);}}>
          <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 4v6h6M4 10a8 8 0 1 1 2 8" stroke="currentColor" strokeWidth="2" fill="none" strokeLinejoin="round" strokeLinecap="round"/></svg>
        </button>
      </div>}
    </div>
    <div className="hardware-stage">
      <canvas ref={canvas} aria-label="Rotate the model by dragging or using arrow keys. Home restores its orientation." />
      <svg key={guide+mode+frame.replay+'-'+fallbackId} className="hardware-drawing" viewBox="0 0 540 352" aria-hidden="true"
        onAnimationEnd={e=>{ if (e.animationName==='uk-hardware-time' && !stopped) select((index+1)%list.length); }}
        dangerouslySetInnerHTML={svg}/>
      {mode==='models' && <div className="hardware-models">
        {boards.map(b=><button key={b.id} type="button" onClick={()=>onSelect?.(b)} aria-label={'Select '+b.name}
          aria-pressed={board===b}><span>{b.id==='heltec-wsl3'?'Stick Lite V3':b.name.replace('Heltec ','')}<small>{b.flashSize.replace('MB',' MB')}</small></span></button>)}
      </div>}
    </div>
    <div className="hardware-caption"><h3>{caption}</h3><p>{hint}</p></div>
    <div className="hardware-view">
      <div className="view-controls">
        <span className="rotate-hint">Drag or use arrow keys to rotate</span>
        <button type="button" className="reset-view" hidden>Reset view</button>
      </div>
      {!model&&<span>Illustrated guide</span>}
    </div>
    <span className="hardware-swatches" aria-hidden="true"><i data-colour="accent"/><i data-colour="base"/><i data-colour="text"/></span>
  </aside>;
}
