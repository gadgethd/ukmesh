// Parametric, solid models. The local drawing plane runs from the USB end
// (x=0) to the radio connector, with the component side facing +Z.
import * as T from './engine.mjs';

const halfPi = Math.PI / 2;
const tau = Math.PI * 2;
// Stylised studio strips in a small static reflection map keep the board
// readable in dark mode without an HDR capture or a GPU prefilter pass.
function reflections(theme) {
  const surfaces = Array.from({length:6}, (_,i) => {
    const canvas = document.createElement('canvas');
    canvas.width = canvas.height = 128;
    const ctx = canvas.getContext('2d');
    const gradient = ctx.createLinearGradient(0,0,42,128);
    const palette = i === 2 ? ['#263a42','#8ea8c4',theme.text,'#52698a','#293d61'] :
      ['#111e20','#536985','#273c5b',theme.base,'#334962'];
    palette.forEach((c,j)=>gradient.addColorStop(j/4,c));
    ctx.fillStyle = gradient;
    ctx.fillRect(0,0,128,128);
    if (i !== 3) {
      ctx.translate(-8,-20);
      ctx.rotate(.42);
      ctx.fillStyle = theme.accent;
      ctx.fillRect(56,-64,13,250);
      ctx.fillRect(74,-64,3,250);
    }
    return canvas;
  });
  const map = new T.CubeTexture(surfaces);
  map.colorSpace = T.SRGBColorSpace;
  map.needsUpdate = true;
  return map;
}
const lit = color => new T.MeshBasicMaterial({ color });

function add(parent, child, x, y, z) {
  child.position.set(x, -y, z);
  parent.add(child);
  return child;
}
const group = (parent, x = 0, y = 0, z = 0) => add(parent, new T.Group(), x,y,z);
const mesh = (parent, shape, material, x,y,z) => {
  const part = add(parent, new T.Mesh(shape, material), x, y, z);
  part.castShadow = !material.isMeshBasicMaterial;
  part.receiveShadow = part.castShadow;
  return part;
};

// Join identical, stationary parts within an assembly (pins, pads, threads)
// into single GPU draw calls. Moving assemblies keep their own transforms.
function instanceParts(parent) {
  const batches = new Map();
  for (const part of parent.children) {
    if (part.isGroup) instanceParts(part);
    if (!part.isMesh || part.isInstancedMesh) continue;
    const key = part.geometry.uuid + part.material.uuid;
    if (!batches.has(key)) batches.set(key, []);
    batches.get(key).push(part);
  }
  for (const parts of batches.values()) {
    if (parts.length < 3) continue;
    const [sample] = parts;
    const batch = new T.InstancedMesh(sample.geometry, sample.material, parts.length);
    batch.castShadow = sample.castShadow;
    batch.receiveShadow = sample.receiveShadow;
    parts.forEach((part, i) => {
      part.updateMatrix();
      batch.setMatrixAt(i, part.matrix);
      parent.remove(part);
    });
    parent.add(batch);
  }
}

function texture(width, height, paint, pixels = false) {
  const canvas = document.createElement('canvas');
  canvas.width = width;
  canvas.height = height;
  paint(canvas.getContext('2d'));
  const map = new T.CanvasTexture(canvas);
  map.colorSpace = T.SRGBColorSpace;
  map.anisotropy = 4;
  if (pixels) map.magFilter = T.NearestFilter;
  return map;
}

export function createWorkshop(theme) {
  // Materials and geometries are shared between board views. No external
  // textures, HDR maps, photos or downloaded manufacturer meshes.
  const envMap = reflections(theme);
  const normal = (color, metal = .12, rough = .55) => new T.MeshPhongMaterial({
    color, shininess: 12 + (1-rough)*65, specular: metal > .4 ? 0x53637a : 0x121c2a,
    envMap, reflectivity:metal*.32, combine:T.MixOperation,
  });
  const m = {
    pcb: normal(0x142234), pearl: normal(0xdce6ed), edge: normal(0x42536b),
    blue: normal(0x31474d,.32,.44), stripe: normal(theme.accent,.32,.42),
    panel: normal(0x1b3034,.32,.46), base: normal(0x101b2b), hole: normal(0x040914),
    black: normal(0x111722), silk: lit(0xcfdef1), slate: lit(0x17253a),
    gold: normal(0xffbc38,.64,.36), nickel: normal(0xa9b9d2,.65,.35),
    silver: normal(0xd0dae7,.7,.24), ivory: normal(0xfdf7e0,.08,.27),
    glass: normal(0x040b15,.23,.18), led: lit(theme.accent), copper: normal(0xc98037,.52,.33),
    rubber: normal(0x1d292b,.05,.66), cable: normal(0x354952,.1,.43),
    plug: normal(theme.accent,.25,.36), green: normal(0x0bad91), pin: normal(0x8897ac,.4,.43),
    highlight: lit(theme.accent), outline: normal(0x296267),
  };
  const geometries = new Map();
  function shape(key, make) {
    if (!geometries.has(key)) geometries.set(key, make());
    return geometries.get(key);
  }
  function box(p, x,y,z, w,h,d, mat, radius = 0) {
    const geometry = shape(['box',w,h,d,radius].join(), () => radius ?
      new T.RoundedBoxGeometry(w,h,d,2,radius) : new T.BoxGeometry(w,h,d));
    return mesh(p, geometry, mat, x,y,z);
  }
  function cylinder(p, x,y,z, r,h, mat, axis = 'z', r2 = r, sides = 24) {
    const geometry = shape(['cyl',r,h,r2,sides].join(), () => new T.CylinderGeometry(r,r2,h,sides));
    const part = mesh(p, geometry, mat, x,y,z);
    if (axis === 'x') part.rotation.z = -halfPi;
    if (axis === 'z') part.rotation.x = halfPi;
    return part;
  }
  function ring(p, x,y,z, r,t,mat, axis = 'z') {
    const geometry = shape(['ring',r,t].join(), () => new T.TorusGeometry(r,t,7,28));
    const part = mesh(p, geometry, mat, x,y,z);
    if (axis === 'y') part.rotation.x = halfPi;
    return part;
  }
  function tube(p, points, radius, mat) {
    const path = new T.CatmullRomCurve3(points.map(([x,y,z]) => new T.Vector3(x,-y,z)));
    const geometry = shape(['tube',...points,radius].join(), () => new T.TubeGeometry(path,30,radius,12,false));
    return mesh(p, geometry, mat, 0,0,0);
  }
  const print = new Map();
  function text(p,x,y,z,label,w,h,white = true,back = false) {
    const key = [label,w,h,white].join();
    if (!print.has(key)) {
      const map = texture(Math.ceil(96*w/h),96, ctx => {
        ctx.font = '800 74px '+theme.font;
        ctx.textBaseline = 'middle';
        ctx.textAlign = 'center';
        ctx.fillStyle = white ? '#d7e6f9' : '#112238';
        ctx.fillText(label,ctx.canvas.width/2,51,ctx.canvas.width);
      });
      print.set(key, new T.MeshBasicMaterial({ map, transparent:true, depthWrite:false }));
    }
    const part = mesh(p, shape(['face',w,h].join(), () => new T.PlaneGeometry(w,h)), print.get(key), x,y,z);
    if (back) part.rotation.y = Math.PI;
    return part;
  }
  function screw(p,x,y,z,r=7) {
    cylinder(p,x,y,z,r+1.2,1.4,m.hole);
    cylinder(p,x,y,z+1,r,1.8,m.nickel);
    cylinder(p,x,y,z+2,r-.7,1.3,m.silver);
    box(p,x,y,z+2.7,r*1.25,1.4,.25,m.pcb);
    box(p,x,y,z+2.7,1.4,r*1.25,.25,m.pcb);
  }
  function socket(p,x,y) {
    box(p,x,y,1,18,18,2,m.nickel,1);
    cylinder(p,x,y,3,8.3,4,m.gold);
    cylinder(p,x,y,5,6,1,m.ivory);
    ring(p,x,y,5,7.4,1.05,m.gold);
    cylinder(p,x,y,5.4,1.9,2,m.gold);
  }
  function chip(p,x,y,z,legs,side) {
    const length = legs * 5.2;
    box(p,x,y,z,18,length,6,m.black,1.2);
    cylinder(p,x-5,y-length/2+4,z + side*3.1,1.1,.2,m.edge);
    for (let i=0; i<legs; i++) {
      box(p,x,y+(i+.5)*5.2-length/2,z-side*1.5,25,2.7,1.5,m.pin);
    }
  }
  function smd(p,x,y,side,mat,vertical = false) {
    const z = side > 0 ? 1.4 : -10.4;
    box(p,x,y,z,vertical ? 6 : 12,vertical ? 12 : 6,2.5,m.nickel,.5);
    box(p,x,y,z,vertical ? 6.1 : 7,vertical ? 7 : 6.1,2.8,mat,.4);
  }
  function button(p, x,y,stick,v4,sign) {
    box(p,x,y,3.1,26,16,6,m.black,1.3);
    box(p,x,y,6,27,16,3,m.silver,1.1);
    const cap = group(p, x, y, 7.5);
    if (stick) {
      box(cap,0,sign*10,-3.5,13,9,6,m.black,1.1);
    } else {
      cylinder(p,x,y,7.6,7.5,1.2,m.hole);
      cylinder(cap,0,0,2.3,6.3,4.6,v4 ? m.ivory : m.rubber);
      cylinder(cap,0,0,4.7,5.9,.6,v4 ? m.ivory : m.black);
      for (const dx of [-10,10]) for (const dy of [-5,5]) cylinder(p,x+dx,y+dy,7.7,1,1,m.black);
    }
    return cap;
  }

  function circuitBoard(p, stick, v4, h) {
    const mat = !stick && !v4 ? m.pearl : m.pcb;
    const pads = stick ? 20 : 18;
    const outline = new T.Shape();
    const corners = stick
      ? [[0,6],[6,0],[369,0],[380,11],[380,133],[369,144],[6,144],[0,138]]
      : [[0,15],[15,0],[301,0],[301,21],[324,44],[324,112],[301,135],[301,156],[15,156],[0,141]];
    corners.forEach(([x,y],i) => i ? outline.lineTo(x,-y) : outline.moveTo(x,-y));
    outline.closePath();
    for (const y of [6.5, h-6.5]) for (let i=0; i<pads; i++) {
      const x = stick ? 45 + i*15.4 : 21 + i*15.9;
      const hole = new T.Path();
      hole.absarc(x,-y,2.85,0,tau,false);
      outline.holes.push(hole);
      for (const z of [-9,0]) ring(p,x,y,z,3.87,1.07,stick ? m.nickel : m.gold);
    }
    const pcb = shape('pcb' + stick, () => new T.ExtrudeGeometry(outline,{depth:9, bevelEnabled:false,curveSegments:7}));
    mesh(p, pcb, mat, 0,0,-9);
    // Layout landmarks on the reverse, simplified from Heltec’s V3.7
    // and V4.3.1 dimension drawings. Show the boards without loose headers.
    for (let i=0; i<7; i++) {
      box(p,119+i*6,72,-9.3,1.1,54,.4,v4 ? m.outline : m.pin);
      box(p,109+i*6,38,-9.3,1.1,23,.4,v4 ? m.outline : m.pin).rotation.z = .94;
    }
    const connector = (x,y,w,h) => {
      box(p,x,y,-19,w,h,20,m.ivory,1.8);
      box(p,x-w*.32,y,-19,w*.4,h-7,14,m.hole);
      for (const dy of [-6,6]) box(p,x-w*.33,y+dy,-19,w*.42,2,3,m.gold);
    };
    if (v4) {
      connector(23,49,32,46);
      connector(23,107,32,46);
      connector(254,78,33,93);
      const wifi = group(p,106,59,-9);
      wifi.rotation.x = Math.PI;
      socket(wifi,0,0);
      chip(p,49,78,-12,3,-1);
      chip(p,124,106,-12,3,-1);
    } else {
      connector(30,h/2,26,30);
      box(p,72,h/2,-13,32,32,8,m.black,2);
      for (const y of [33,121]) chip(p,25,y,-12,3,-1);
      chip(p,105,h/2,-12,3,-1);
    }
    const u = v4 ? 166 : stick ? 188 : 149;
    const v = v4 ? 109 : h/2;
    box(p,u,v,-12,44,44,6,m.black,2);
    text(p,u,v,-15.3,'ESP32',33,10,true,true);
    for (let i=0; i<5; i++) {
      smd(p,53 + 7*i,72,1,i%3 ? m.black : m.copper,true);
      smd(p,100+i*14,24,-1,i%2 ? m.black : m.copper);
      smd(p,54+i*13,127,-1,i%2 ? m.copper : m.black,true);
      smd(p,194+i*7,67,-1,i%2 ? m.copper : m.black,true);
    }
    const title = v4 ? 'Heltec V4' : stick ? 'WSL V3' : 'Heltec V3';
    text(p,stick ? 290 : 210,107,-9.4,title,v4 ? 40 : 62,12,v4 || stick,true);
  }

  // Only the pixel path, shared with the fallback illustration, reaches
  // this texture. Clear it when the display is dark or the session ends.
  const oledMap = texture(512,256,()=>{},true);
  const oledMaterial = new T.MeshBasicMaterial({ map:oledMap });
  function oled(pixels) {
    const ctx = oledMap.image.getContext('2d');
    ctx.setTransform(4,0,0,4,0,0);
    ctx.fillStyle = '#010711';
    ctx.fillRect(0,0,128,64);
    if (pixels) {
      ctx.fillStyle = theme.accent;
      ctx.fill(new Path2D(pixels));
    }
    oledMap.needsUpdate = true;
  }

  const glass = new T.MeshBasicMaterial({
    map:texture(320,160,ctx=>{
      const shine = ctx.createLinearGradient(8,0,282,139);
      for (const [offset,tint] of [[0,'#142438'],[.33,'#0c1724'],[.34,'#17293d'],[.49,'#0f2031'],
        [.5,'#050e19'],[.94,'#06101d'],[1,'#0d1926']]) shine.addColorStop(offset,tint);
      ctx.fillStyle = shine;
      ctx.fillRect(0,0,320,160);
    }),
  });
  function lens(p,x,y,z,w,h) {
    mesh(p,shape('lens'+w,()=>new T.PlaneGeometry(w,h)),glass,x,y,z);
  }
  function display(p, v4) {
    box(p,196,78,8,210,122,14,v4 ? m.base : m.nickel,5);
    box(p,196,78,14,210,122,5,v4 ? m.pcb : m.pearl,2.4);
    box(p,196,78,17,166,106,4,m.glass,2);
    box(p,196,78,19,151,77,.9,m.hole);
    if (v4) {
      for (const x of [103,289]) for (const y of [29,127]) screw(p,x,y,16);
    } else {
      box(p,195,134,17,143,10,3,m.black,1.5);
      box(p,284,26,18,25,17,2,m.green,1);
      for (const x of [102,290]) cylinder(p,x,127,17,6,1.5,m.pin);
    }
    lens(p,196,78,19.5,148,74);
    const panel = group(p,196,78,19.75);
    mesh(panel,shape('oled',()=>new T.PlaneGeometry(148,74)),oledMaterial,0,0,0);
    const boot = group(p,196,78,19.65);
    text(boot,0,-4,0,'HELTEC',90,23);
    text(boot,0,11,0,'A U T O M A T I O N',80,10);
    return {panel,boot};
  }

  function shield(p) {
    box(p,196,74,6,188,97,12,m.nickel,3);
    box(p,93,66,6,30,72,12,m.nickel,2);
    box(p,302,83,6,34,79,12,m.nickel,2);
    box(p,196,74,12,180,90,1,m.silver,.45);
    text(p,147,43,12.8,'HELTEC',68,17,false);
    text(p,194,73,12.8,'ESP32S3 + SX1262',162,19,false);
    text(p,163,100,12.8,'LoRa + WiFi + BLE',100,13,false);
    box(p,254,100,12.8,30,16,1,m.black,.4);
    text(p,254,100,13.5,'V3',22,13);
    box(p,351,72,2,44,104,4,m.black,2);
    for (const [x,y,w,h] of [[338,72,7,90],[362,51,8,48],[350,31,28,8],[352,111,28,9],[358,94,16,28]]) {
      box(p,x,y,4,w,h,1,m.gold);
    }
    socket(p,89,113);
    socket(p,308,32);
  }

  function usb(p,y) {
    // A hollow socket, a recessed tongue and a separate sliding plug.
    box(p,20,y,1,51,55,3,m.nickel,1);
    box(p,20,y,16,51,55,2.8,m.silver,1.3);
    for (const sign of [-1,1]) {
      box(p,20,y+sign*26,8.5,51,3,14,m.silver,1.5);
      box(p,20,y+sign*11,17.5,6,9,.3,m.black);
      box(p,41,y+sign*12,17.5,9,10,.3,m.black);
    }
    box(p,36,y,8,18,49,14,m.hole);
    box(p,14,y,8,33,39,3,m.pcb,1.4);
    const lead = group(p,-7,y,8.5);
    box(lead,-45,0,0,89,56,31,m.plug,7);
    box(lead,14,0,0,31,46,13,m.silver,5);
    box(lead,-104,0,0,40,39,27,m.plug,7);
    for (let i=0; i<4; i++) box(lead,-94-8*i,0,0,2.6,39.5,27.4,m.panel,1.2);
    cylinder(lead,-271,0,0,12,300,m.rubber,'x');
    box(lead,-46,0,15.6,27,1.8,.3,m.silk);
    for (const sign of [-1,1]) {
      box(lead,-45+sign*3,sign*4,15.6,10,1.8,.3,m.silk).rotation.z = -sign*.83;
      box(lead,-38+sign*3,sign*7,15.6,6,1.8,.3,m.silk);
    }
    cylinder(lead,-59,0,15.6,3,.3,m.silk);
    cylinder(lead,-38,-7,15.6,2.5,.3,m.silk);
    box(lead,-32,7,15.6,5,5,.3,m.silk);
    cylinder(lead,-30,0,15.6,.2,8,m.silk,'x',4,4);
    return lead;
  }

  function heltec(id) {
    const stick = id === 'heltec-wsl3', v4 = id === 'heltec-v4';
    const p = new T.Group();
    const h = stick ? 144 : 156;
    circuitBoard(p,stick,v4,h);
    const x = stick ? 21 : 23, y = stick ? 5 : 27;
    const prg = button(p,x,y,stick,v4,-1);
    const rst = button(p,x,h-y,stick,v4,1);
    text(p,x,stick ? 23 : 42,.4,stick ? 'USER' : 'PRG',28,10,v4 || stick);
    text(p,x,stick ? 121 : 114,.4,'RST',24,10,v4 || stick);
    const lead = usb(p,h/2);
    const lamp = group(p,56,h-25,2);
    box(lamp,0,0,0,11,7,4,m.led,1.3);
    const screens = stick ? {} : display(p,v4);
    if (stick) {
      shield(p);
      chip(p,54,32,4,4,1);
      chip(p,54,95,4,4,1);
    } else {
      socket(p,313,78);
      if (!v4) socket(p,75,27);
      chip(p,57,43,4,4,1);
      chip(p,59,97,4,4,1);
      for (const [x,y] of [[47,21],[73,119],[72,132],[81,101]]) smd(p,x,y,1,m.copper);
      if (v4) {
        smd(p,72,23,1,m.black);
        for (const y of [42,54,102,114]) ring(p,309,y,.6,3.2,1,m.gold);
      }
      box(p,79,51,1,15,23,2,v4 ? m.pearl : m.pcb,.9);
      text(p,79,51,2.2,v4 ? 'V4' : 'V3',21,14,!v4).rotation.z = halfPi;
    }
    instanceParts(p);
    return { p, prg,rst,stick,lead,lamp,...screens };
  }


  function enclosure() {
    const p = new T.Group();
    box(p,155,86,-12,310,172,28,m.base,13);
    box(p,155,86,1,309,171,6,m.stripe,3);
    box(p,155,86,13,310,172,22,m.blue,11);
    box(p,155,86,24,287,149,3,m.panel,1.5);
    box(p,149,83,26,224,115,5,m.hole,2.5);
    box(p,149,83,29,217,108,3,m.glass,1.5);
    lens(p,149,83,30.6,213,104);
    for (const x of [23,287]) for (const y of [24,148]) screw(p,x,y,25,6.5);
    for (let i=0; i<5; i++) box(p,279,65+10*i,26,18,4,1.4,m.hole,.65);
    cylinder(p,23,86,26,5,2,m.edge);
    text(p,150,151,25.7,'868 MHz',98,14);
    text(p,155,83,-26.1,'868 MHz',132,25,true,true);
    for (let i=0; i<8; i++) box(p,155,116+i*4,-26,94,1,1,m.edge);
    const socket = group(p,238,0,0);
    cylinder(socket,0,-4,0,23,12,m.panel,'y');
    cylinder(socket,0,-13,0,21,9,m.gold,'y',21,6);
    cylinder(socket,0,-30,0,13,33,m.gold,'y');
    for (let i=0; i<7; i++) ring(socket,0,-21-i*3.8,0,13.2,1.3,m.gold,'y');
    cylinder(socket,0,-47,0,10,2,m.ivory,'y');
    cylinder(socket,0,-49,0,1.8,7,m.gold,'y');
    const whip = group(p,238,0,0);
    cylinder(whip,0,-98,0,9,99,m.rubber,'y',15);
    cylinder(whip,0,-147,0,7,6,m.rubber,'y',9);
    cylinder(whip,0,-43,0,16,29,m.base,'y');
    cylinder(whip,0,-52,0,16.5,5,m.stripe,'y');
    cylinder(whip,0,-30,0,21,25,m.rubber,'y');
    for (let i=0; i<30; i++) {
      const a = i*tau/30;
      cylinder(whip,20.5*Math.cos(a),-30,20.5*Math.sin(a),1.45,23,i ? m.panel : m.highlight,'y');
    }
    box(whip,0,-30,21,3,20,1.3,m.highlight);
    instanceParts(p);
    return { p, whip };
  }

  function snapLead(p) {
    const snap = group(p,313,78,0);
    tube(snap, [[16,0,12],[42,0,12],[93,-19,14],[149,-24,12],[215,-8,14]],4.8,m.rubber);
    cylinder(snap,0,0,10,10,10,m.gold);
    ring(snap,0,0,6,9.6,1,m.gold);
    cylinder(snap,0,0,15,8.4,1,m.silver);
    box(snap,11,0,12,18,11,9,m.gold,2);
    cylinder(snap,23,0,12,6,10,m.nickel,'x');
    for (const x of [21,25]) cylinder(snap,x,0,12,6.2,2,m.gold,'x');
    return snap;
  }

  const models = new Map();
  function get(id) {
    if (models.has(id)) return models.get(id);
    const item = id === 'case' ? enclosure() : heltec(id);
    if (id === 'heltec-v4') item.snap = snapLead(item.p);
    models.set(id,item);
    return item;
  }
  function dispose() {
    for (const item of models.values()) item.p.traverse(obj => {
      if (obj.isInstancedMesh) obj.dispose();
    });
    envMap.dispose();
    for (const entry of geometries.values()) entry.dispose();
    for (const material of [...Object.values(m), ...print.values(),oledMaterial,glass]) {
      material.map?.dispose();
      material.dispose();
    }
  }
  return { get, oled, dispose };
}
