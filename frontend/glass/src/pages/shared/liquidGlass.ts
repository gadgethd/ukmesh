/** The small bevel lens is reused on glass controls. Only its background is
 * displaced. The lettering and focus ring are always in an undistorted layer.
 * No screen captures, pixel readback of page content or per-frame canvas. */
const svgNS='http://www.w3.org/2000/svg';
let lensTexture:string|undefined;
function makeLens(){
  if(lensTexture)return lensTexture;
  const w=210,h=48,r=h/2;
  const sheet=document.createElement('canvas');
  sheet.width=w;sheet.height=h;
  const ctx=sheet.getContext('2d');
  if(!ctx)return;
  const pixels=ctx.createImageData(w,h);
  for(let y=0;y<h;y++)for(let x=0;x<w;x++){
    const u=x+.5-Math.max(r,Math.min(w-r,x+.5)),v=y+.5-r;
    const d=Math.hypot(u,v);
    const inset=Math.min(1,Math.max(0,(r-d)/10));
    // Project a smoothly rounded edge towards the flat centre. The image
    // channels encode signed horizontal and vertical sampling offsets.
    const slope=Math.cos(inset*Math.PI*.5);
    const angle=Math.atan(3.2*slope*slope);
    const offset=108*Math.tan(angle-Math.asin(Math.sin(angle)/1.46))/Math.max(d,.01);
    const i=(y*w+x)*4;
    pixels.data[i]=127.5-u*offset;
    pixels.data[i+1]=127.5-v*offset;
    pixels.data[i+2]=128;
    pixels.data[i+3]=255;
  }
  ctx.putImageData(pixels,0,0);
  lensTexture=sheet.toDataURL();
  return lensTexture;
}

const targets='.site-nav__link, .site-jump, .site-header__owner, .site-btn, .home-finder input, .archive-query input, .oh-start a, .directory-results a, .stats-page__tab, .control-button, .primary-button, .radio-mode a, .owner-node-identity, .atlas-modes button, .atlas-ranking button, .ref-filter button, .tropo-page__play, .tropo-page__jump, .analysis-switch button, .document-topics a';
export function attachGlass(doc:Document){
  const win=doc.defaultView;
  if(!win)return;
  const root=doc.documentElement;
  const motion=win.matchMedia('(prefers-reduced-motion: reduce), (prefers-reduced-transparency: reduce), (forced-colors: active)');
  const svg=doc.createElementNS(svgNS,'svg');
  svg.setAttribute('aria-hidden','true');
  svg.setAttribute('width','0');svg.setAttribute('height','0');
  svg.style.cssText='position:fixed;pointer-events:none;inset:0 auto auto 0;';
  // Unsupported browsers retain the CSS blur, tint and rim. If a privacy
  // setting blocks canvas, the rest of the page still works normally.
  try {
    const map=makeLens();
    if(map){
      const filter=doc.createElementNS(svgNS,'filter');
      const image=doc.createElementNS(svgNS,'feImage');
      const lens=doc.createElementNS(svgNS,'feDisplacementMap');
      for(const node of [filter,image]){
        node.setAttribute('x','0');node.setAttribute('y','0');
        node.setAttribute('width','100%');node.setAttribute('height','100%');
      }
      filter.id='ukm-control-lens';filter.setAttribute('color-interpolation-filters','sRGB');
      image.setAttribute('preserveAspectRatio','none');
      image.setAttribute('href',map);image.setAttribute('result','normal');
      lens.setAttribute('in','SourceGraphic');lens.setAttribute('in2','normal');
      lens.setAttribute('xChannelSelector','R');lens.setAttribute('yChannelSelector','G');
      lens.setAttribute('scale','40');
      filter.append(image,lens);svg.append(filter);doc.body.append(svg);
      root.style.setProperty('--glass-refraction','url("#ukm-control-lens")');
    }
  }catch{ /* decorative enhancement only */ }

  let hover:HTMLElement|null=null,frame=0,x=0,y=0;
  function reset(){
    if(frame)win?.cancelAnimationFrame(frame);
    frame=0;
    if(!hover)return;
    hover.style.removeProperty('--light-x');
    hover.style.removeProperty('--light-y');
    hover.removeAttribute('data-lit');
    hover=null;
  }
  function light(e:PointerEvent){
    if(motion.matches||root.hasAttribute('data-motion-paused'))return;
    const el=(e.target as Element|null)?.closest<HTMLElement>(targets)??null;
    if(el!==hover)reset();
    if(!el||!win)return;
    hover=el;x=e.clientX;y=e.clientY;
    if(!frame)frame=win.requestAnimationFrame(()=>{
      frame=0;
      if(!hover?.isConnected){reset();return}
      const rect=hover.getBoundingClientRect();
      hover.style.setProperty('--light-x',Math.round(x-rect.left)+'px');
      hover.style.setProperty('--light-y',Math.round(y-rect.top)+'px');
      hover.setAttribute('data-lit','');
    })
  }
  function touchEnd(e:PointerEvent){if(e.pointerType==='touch')reset()}
  function sync(){
    if(doc!==document)root.toggleAttribute('data-motion-paused',document.documentElement.hasAttribute('data-motion-paused'));
    reset();
  }
  sync();
  const passive={passive:true};
  doc.addEventListener('pointermove',light,passive);
  doc.addEventListener('pointerdown',light,passive);
  doc.addEventListener('pointerup',touchEnd,passive);
  doc.addEventListener('pointerleave',reset);
  doc.addEventListener('pointercancel',reset);
  win.addEventListener('blur',reset);
  window.addEventListener('ukmesh-motion',sync);
  motion.addEventListener('change',reset);
  return ()=>{
    reset();svg.remove();root.style.removeProperty('--glass-refraction');
    doc.removeEventListener('pointermove',light);
    doc.removeEventListener('pointerdown',light);
    doc.removeEventListener('pointerup',touchEnd);
    doc.removeEventListener('pointerleave',reset);
    doc.removeEventListener('pointercancel',reset);
    win.removeEventListener('blur',reset);
    window.removeEventListener('ukmesh-motion',sync);
    motion.removeEventListener('change',reset);
  };
}
