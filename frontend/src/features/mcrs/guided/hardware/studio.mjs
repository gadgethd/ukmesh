import * as T from './engine.mjs';
import { createWorkshop } from './parts.mjs';
import { direction } from './art.mjs';
import { views } from './poses.mjs';

const rad = Math.PI / 180;
function ease(t,a,b) {
  const k = Math.min(1, Math.max(0,(t-a)/(b-a)));
  return k*k*(3-2*k);
}

function moveParts(model, mode, t, lit, factory) {
  let changed = false;
  function move(part, axis, value) {
    if (part[axis] === value) return;
    part[axis] = value;
    changed = true;
  }
  if (model.whip) {
    const fit = mode === 'type' ? t : 1;
    const turn = ease(fit,.26,.66);
    move(model.whip.position, 'y', 24*(1-ease(fit,.08,.3)) + 36*(1-turn));
    move(model.whip.rotation, 'y', turn * Math.PI * 4);
    return changed;
  }
  const cable = mode === 'cable';
  model.lead.visible = !['models','snap'].includes(mode);
  move(model.lead.position, 'x', -7 - (cable ? 108*(1-ease(t,.26,.62)) : 0));
  move(model.lamp, 'visible', model.lead.visible && (!cable || t >= .64));
  if (model.snap) {
    model.snap.visible = mode === 'snap';
    if (model.snap.visible) move(model.snap.position, 'z', 56*(1-ease(t,.29,.68)));
  }
  const held = mode === 'keys' ? ease(t,.16,.2) - ease(t,.63,.67) : 0;
  const tap = mode === 'keys' || mode === 'reset' ? ease(t,.42,.44) - ease(t,.49,.52) : 0;
  if (model.stick) {
    move(model.prg.position, 'y', -5 - 4*held);
    move(model.rst.position, 'y', -139 + 4*tap);
  } else {
    move(model.prg.position, 'z', 7.5 - 3*held);
    move(model.rst.position, 'z', 7.5 - 3*tap);
    move(model.boot, 'visible', cable && factory && t > .69);
    model.panel.visible = lit;
  }
  return changed;
}

function lighting(scene,theme) {
  const key = new T.DirectionalLight(theme.text,1.48);
  key.position.set(-230,460,640);
  key.castShadow = true;
  key.shadow.mapSize.set(1024,1024);
  Object.assign(key.shadow.camera, { left:-360,right:360,top:360,bottom:-360,near:100,far:1500 });
  key.shadow.normalBias = .55;
  key.shadow.bias = -.00022;
  const rim = new T.DirectionalLight(theme.accent,1.24);
  rim.position.set(400,230,-90);
  scene.add(key,rim,new T.HemisphereLight(0xf6fbfb,0x66858d,1.05));
}

// There is no permanent render loop. Repaint for the finite demonstration,
// when the user moves a model, or when the stage changes size.
export function createStudio(canvas,context,guide,theme) {
  const renderer = new T.WebGLRenderer({ canvas,context,alpha:true,antialias:true });
  renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1,2));
  renderer.shadowMap.enabled = true;
  renderer.shadowMap.type = T.PCFShadowMap;
  const scene = new T.Scene();
  const camera = new T.OrthographicCamera(-270,270,176,-176,1,3400);
  camera.position.z = 1700;
  lighting(scene,theme);
  const workshop = createWorkshop(theme);
  const stage = new T.Group();
  scene.add(stage);
  const reset = guide.querySelector('.reset-view');
  const hint = guide.querySelector('.rotate-hint');
  const controls = guide.querySelector('.view-controls');
  const events = new AbortController();
  const options = { signal: events.signal };
  let mode, frame, clock, items = [], pointer, width, height;
  let yaw = 0, pitch = 0, inspecting = false, lit = false, cues;
  const point = new T.Vector3();
  function project(part,x=0,y=0,z=0) {
    part.localToWorld(point.set(x,y,z));
    return [270+point.x, 176-point.y];
  }
  function position(target, coords) {
    target.setAttribute('transform', 'translate(' + coords.join(' ') + ')');
  }
  function align(model) {
    if (cues.arrow) {
      const usb = mode === 'cable';
      const start = usb ? project(model.lead,29.5) : project(model.snap,0,0,5);
      const end = usb ? project(model.p,-6,model.stick ? -72 : -78,8.5) : project(model.p,313,-78,6);
      cues.arrow.setAttribute('transform', direction(start, end));
      if (cues.socket) position(cues.socket,end);
    }
    if (cues.prg || cues.rst) {
      const front = Math.cos(pitch-items[0].pose.pitch*rad)*Math.cos(yaw+items[0].pose.turn*rad) > .1;
      for (const key of ['prg','rst']) {
        if (!cues[key]) continue;
        const coords = model.stick ? project(model[key],0,key === 'prg' ? 10 : -10,-3.5) : project(model[key],0,0,5);
        position(cues[key],coords);
        cues[key].setAttribute('visibility',front ? 'visible' : 'hidden');
      }
    }
    if (cues.signal) position(cues.signal,project(model.whip,0,138));
    if (cues.turn) position(cues.turn,project(model.whip,0,36));
  }
  let dirty = true;
  const draw = () => {
    if (!mode || context.isContextLost()) return;
    const duration = clock?.effect.getTiming().duration;
    const t = clock && duration && clock.playState !== 'idle' ? Math.min(1,clock.currentTime / duration) : 1;
    // A short camera move joins the cable, buttons and port examples.
    // Hand rotation is independent and never changes the player clock.
    const blend = ease(t,0,.105);
    for (const item of items) {
      const { model, pose, pivot, from } = item;
      // While the user reads a step, the progress strip can run on its
      // own. Redraw shadows and geometry only when something has moved.
      if (from) {
        dirty = true;
        if (blend === 1) item.from = null;
      }
      if (moveParts(model,mode,t,lit,guide.dataset.display === 'factory')) dirty = true;
      if (!dirty) continue;
      const at = key => from && blend < 1 ? from[key]+(pose[key]-from[key])*blend : pose[key];
      pivot.position.set(at('x') - 270,176 - at('y'),0);
      pivot.scale.setScalar(at('zoom'));
      pivot.rotation.set(pitch-at('pitch')*rad,yaw+at('turn')*rad,-at('spin')*rad,'ZXY');
      if (items.length === 1) align(model);
    }
    if (dirty) renderer.render(scene,camera);
    dirty = false;
    const end = mode === 'picker' ? .11 : .72;
    if (clock?.playState === 'running' && t < end && !document.hidden) frame = requestAnimationFrame(draw);
  };
  function refresh() {
    // Explicit Play can create the first animation after a reduced-motion
    // render. Use the same clock as the SVG overlay on every resume.
    clock = guide.querySelector('.illustration')?.getAnimations().find(a=>a.animationName==='uk-hardware-time');
    dirty = true;
    cancelAnimationFrame(frame);
    draw();
  }
  function resize() {
    const area = canvas.parentElement.getBoundingClientRect();
    if (!area.width || !area.height || (width === area.width && height === area.height)) return;
    width = area.width;
    height = area.height;
    const unit = Math.max(540/width,352/height)/2;
    Object.assign(camera, {left:-unit*width,right:unit*width,top:unit*height,bottom:-unit*height});
    camera.updateProjectionMatrix();
    renderer.setSize(width,height,false);
    return true;
  }
  const observer = new ResizeObserver(() => { if (resize()) refresh(); });
  observer.observe(canvas.parentElement);

  function inspect(active) {
    if (!active) {
      pitch = yaw = 0;
      pointer = null;
    }
    if (active !== inspecting) {
      inspecting = active;
      guide.classList.toggle('inspecting',active);
      reset.hidden = !active;
      hint.hidden = active;
    }
    refresh();
  }
  function show(next,board,pixels,transition) {
    const last = items.length === 1 ? items[0].pose : null;
    const same = last && last.id === board;
    const from = transition && same && next !== 'cable' ? last : null;
    if (!same || (!transition && next !== mode)) {
      inspecting = false;
      reset.hidden = true;
      hint.hidden = false;
      guide.classList.remove('inspecting');
      pointer = null;
      pitch = yaw = 0;
    }
    stage.clear();
    mode = next;
    const drawing = guide.querySelector('.illustration');
    cues = {
      arrow:drawing.querySelector('.direction'), socket:drawing.querySelector('.socket-anchor'),
      prg:drawing.querySelector('.mark-prg'), rst:drawing.querySelector('.mark-rst'),
      signal:drawing.querySelector('.aerial-waves.three-only'), turn:drawing.querySelector('.turn-centre'),
    };
    lit = Boolean(pixels);
    workshop.oled(pixels);
    items = views(mode,board).map(pose => {
      const model = workshop.get(pose.id);
      const pivot = new T.Group();
      model.p.position.set(-pose.cx,pose.cy,0);
      pivot.add(model.p);
      stage.add(pivot);
      return {model,pose,pivot,from};
    });
    controls.hidden = items.length > 1;
    canvas.tabIndex = controls.hidden ? -1 : 0;
    canvas.classList.toggle('rotatable', !controls.hidden);
    resize();
    refresh();
  }

  canvas.addEventListener('pointerdown', e => {
    if (controls.hidden || !e.isPrimary || e.button !== 0) return;
    canvas.setPointerCapture(e.pointerId);
    pointer = { id:e.pointerId, x:e.clientX, y:e.clientY, pitch, yaw };
  }, options);
  canvas.addEventListener('pointermove', e => {
    if (!pointer || pointer.id !== e.pointerId) return;
    const dx = e.clientX - pointer.x, dy = e.clientY - pointer.y;
    if (!inspecting && Math.hypot(dx,dy) < 4) return;
    yaw = pointer.yaw + dx * 5/width;
    pitch = pointer.pitch + dy * 4/height;
    inspect(true);
  }, options);
  canvas.addEventListener('lostpointercapture', () => { pointer = null; }, options);
  canvas.addEventListener('dblclick', () => inspect(false), options);
  canvas.addEventListener('keydown', e => {
    const keys = { ArrowRight:[1,0],ArrowLeft:[-1,0],ArrowUp:[0,-1],ArrowDown:[0,1] };
    if (e.key === 'Home' || e.key === 'Escape') inspect(false);
    else if (keys[e.key]) {
      yaw += keys[e.key][0]*rad*15;
      pitch += keys[e.key][1]*rad*15;
      inspect(true);
    } else return;
    e.preventDefault();
  }, options);
  reset.addEventListener('click', () => { inspect(false); canvas.focus({preventScroll:true}); }, options);
  function dispose() {
    guide.classList.remove('inspecting');
    canvas.tabIndex = -1;
    reset.hidden = true;
    hint.hidden = false;
    events.abort();
    cancelAnimationFrame(frame);
    observer.disconnect();
    workshop.dispose();
    scene.traverse(object=>object.shadow?.dispose());
    renderer.dispose();
  }
  return { show,refresh,dispose };
}
