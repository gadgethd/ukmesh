import 'maplibre-gl/dist/maplibre-gl.css';
import {useEffect,useLayoutEffect,useRef,useState} from 'react';
import type {ImageSource,Map as MapLibreMap,StyleSpecification} from 'maplibre-gl';
import {Map,NavigationControl} from './maplibre.js';
import {buildFallbackStyle,loadFallbackCities,FALLBACK_RASTER_SOURCE_ID} from './basemapFallback.js';
import {archiveLabels} from './archiveBasemap.js';
import {MAP_INITIAL_LOAD_TIMEOUT_MS} from './mapConfig.js';
import './basemap-labels.css';
import type {TropoBounds} from '../../pages/tropoModel.js';

type Props={bounds:TropoBounds;imageUrl:string;opacity:number;retry:()=>void};
type Basemap='loading'|'ready'|'fallback'|'failed'|'no-webgl';
type Frame={url:string;status:'ready'|'failed'};
function corners(b:TropoBounds):[[number,number],[number,number],[number,number],[number,number]] {
  return [[b.west,b.north],[b.east,b.north],[b.east,b.south],[b.west,b.south]];
}

function forecastStyle():StyleSpecification {
  const water={source:'openmaptiles','source-layer':'water'};
  return {
    version:8,
    glyphs:'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf',
    sources:{openmaptiles:{type:'vector',url:'https://tiles.openfreemap.org/planet'}},
    layers:[
      {id:'land',type:'background',paint:{'background-color':'#223e50'}},
      {id:'sea',type:'fill',...water,paint:{'fill-color':'#091b2b','fill-antialias':false}},
      {id:'roads',type:'line',source:'openmaptiles','source-layer':'transportation',
        filter:['in','class','motorway','trunk','primary'],paint:{'line-color':'#86aec1','line-opacity':['interpolate',['linear'],['zoom'],4,0.05,8,0.22],'line-width':0.7}},
      {id:'coast',type:'line',...water,filter:['in','class','ocean','sea','lake'],
        paint:{'line-color':'#8bbacf','line-opacity':0.74,'line-width':['interpolate',['linear'],['zoom'],4,0.55,8,1.15]}},
      {id:'borders',type:'line',source:'openmaptiles','source-layer':'boundary',
        filter:['all',['<=','admin_level',4],['!=','maritime',1]],
        paint:{'line-width':0.9,'line-color':'#a1bfca','line-opacity':0.5,'line-dasharray':[4,4]}},
      {id:'towns',type:'symbol',source:'openmaptiles','source-layer':'place',
        filter:['any',['==',['get','class'],'city'],['all',['==',['get','class'],'town'],['>=',['zoom'],7]]],
        layout:{'text-field':['coalesce',['get','name:en'],['get','name']],'text-font':['Noto Sans Regular'],
          'text-size':['interpolate',['linear'],['zoom'],4,12,6,14,9,16],
          'text-padding':10,'symbol-sort-key':['get','rank']},
        paint:{'text-color':'#f4faff','text-halo-color':'#071624','text-halo-width':1.7}},
    ],
  };
}

export function TropoMap({bounds,imageUrl,opacity,retry}:Props) {
  const container=useRef<HTMLDivElement>(null);
  const mapRef=useRef<MapLibreMap|null>(null);
  const requestFrame=useRef<(()=>void)|null>(null);
  const [base,setBase]=useState<Basemap>('loading');
  const [frame,setFrame]=useState<Frame|null>(null);
  const latest=useRef({bounds,imageUrl,opacity});
  useLayoutEffect(()=>{
    latest.current={bounds,imageUrl,opacity};
  },[bounds,imageUrl,opacity]);
  useLayoutEffect(()=>{requestFrame.current?.()},[imageUrl,bounds]);
  useEffect(()=>{
    const map=mapRef.current;
    if(map?.getLayer('tropo'))map.setPaintProperty('tropo','raster-opacity',opacity);
  },[opacity]);
  useEffect(()=>{
    const el=container.current!;
    let map:MapLibreMap;
    try {
      map=new Map({container:el,style:forecastStyle(),center:[-3.6,55],zoom:5,minZoom:3,maxZoom:10,
        dragRotate:false,pitchWithRotate:false,maxPitch:0,renderWorldCopies:false,attributionControl:{compact:true}});
    } catch {
      el.replaceChildren();
      setBase('no-webgl');
      return;
    }
    mapRef.current=map;
    map.addControl(new NavigationControl({showCompass:false}),'top-right');
    const fit=()=>{
      map.resize();
      const slim=el.clientWidth<760;
      map.fitBounds([[-10.9,49.65],[2.15,60.97]],{duration:0,
        padding:{top:slim?66:36,bottom:slim?62:48,left:slim?12:Math.min(300,el.clientWidth*.24),right:slim?14:64}});
    };
    // Place this alongside the navigation control. Touch devices give the
    // zoom buttons taller hit targets, so a fixed top offset can overlap.
    const reset=document.createElement('button');
    reset.className='maplibregl-ctrl forecast-reset';
    reset.type='button';
    reset.textContent='Fit UK';
    map.addControl({
      onAdd(){reset.addEventListener('click',fit);return reset;},
      onRemove(){reset.removeEventListener('click',fit);reset.remove();},
    },'top-right');
    // A new forecast may change the height of the controls. Preserve the
    // chosen view even when the available map height changes underneath it.
    let width=0;
    const resize=new ResizeObserver(()=>{
      if(el.clientWidth===width)map.resize();
      else{width=el.clientWidth;fit()}
    });
    resize.observe(el);
    let fallback=false,alive=true,cleanup:(()=>void)|undefined;
    let waitingForLand=true,landChanged=false;
    let decoded:ImageSource|undefined;
    let imageTimer:number|undefined;
    let landTimer=window.setTimeout(offline,9500);
    const waitForFrame=()=>{
      decoded=undefined;
      window.clearTimeout(imageTimer);
      setFrame(null);
      imageTimer=window.setTimeout(()=>setFrame({url:latest.current.imageUrl,status:'failed'}),MAP_INITIAL_LOAD_TIMEOUT_MS);
    };
    function offline(){
      if(fallback||!alive)return;
      fallback=true;
      waitingForLand=true;
      decoded=undefined;
      window.clearTimeout(landTimer);
      landTimer=window.setTimeout(()=>setBase('failed'),MAP_INITIAL_LOAD_TIMEOUT_MS);
      setBase('loading');
      setFrame(null);
      const style=buildFallbackStyle('dark');
      delete style.sources[FALLBACK_RASTER_SOURCE_ID];
      style.layers=style.layers.filter(l=>l.id!==FALLBACK_RASTER_SOURCE_ID);
      map.setStyle(style,{diff:false});
      void loadFallbackCities().then(cities=>{
        if(alive)cleanup=archiveLabels(map,{type:'FeatureCollection',features:cities.features.filter(c=>c.properties?.rank===0)});
      }).catch(()=>{});
    }
    // Source "loaded" can also mean every tile failed. Confirm actual map
    // features on screen, independently of the selected forecast raster.
    map.on('render',()=>{
      if(!alive)return;
      if(decoded?.texture&&decoded.loaded()&&decoded.url===latest.current.imageUrl){
        window.clearTimeout(imageTimer);
        setFrame({url:decoded.url,status:'ready'});
        decoded=undefined;
      }
      if(!waitingForLand||!landChanged)return;
      landChanged=false;
      const layers=fallback?['fallback-land','fallback-coast']:['sea','roads','coast','borders','towns'];
      if(!map.getLayer(layers[0])||!map.queryRenderedFeatures({layers}).length)return;
      waitingForLand=false;
      window.clearTimeout(landTimer);
      setBase(fallback?'fallback':'ready');
    });
    map.on('sourcedata',e=>{
      if(waitingForLand&&e.sourceId===(fallback?'fallback-land':'openmaptiles'))landChanged=true;
      if(e.sourceId!=='tropo'||e.sourceDataType!=='metadata')return;
      const source=map.getSource('tropo') as ImageSource|undefined;
      if(!source?.image||source.url!==latest.current.imageUrl)return;
      decoded=source;
      map.setLayoutProperty('tropo','visibility','visible');
    });
    map.on('error',event=>{
      const e=event as typeof event & {sourceId?:string;tile?:unknown};
      if(e.sourceId==='openmaptiles'&&!e.tile)offline();
      if(e.sourceId==='fallback-land'){
        window.clearTimeout(landTimer);
        setBase('failed');
      }
      if(e.sourceId==='tropo'){
        window.clearTimeout(imageTimer);
        setFrame({url:latest.current.imageUrl,status:'failed'});
      }
    });
    map.on('webglcontextlost',()=>{
      waitingForLand=false;
      window.clearTimeout(landTimer);
      setBase('no-webgl');
    });
    map.on('style.load',()=>{
      const frame=latest.current;
      waitForFrame();
      map.addSource('tropo',{type:'image',url:frame.imageUrl,coordinates:corners(frame.bounds)});
      map.addLayer({id:'tropo',type:'raster',source:'tropo',paint:{'raster-opacity':frame.opacity,
        'raster-fade-duration':0,'raster-resampling':'linear'}},fallback?'fallback-coast':'coast');
    });
    requestFrame.current=()=>{
      const source=map.getSource('tropo') as ImageSource|undefined;
      if(!source)return;
      // updateImage retains the previous texture on a failed download.
      // Never leave a different time's raster under the selected timestamp.
      map.setLayoutProperty('tropo','visibility','none');
      waitForFrame();
      source.updateImage({url:latest.current.imageUrl,coordinates:corners(latest.current.bounds)});
    };
    return ()=>{
      alive=false;
      window.clearTimeout(landTimer);
      window.clearTimeout(imageTimer);
      resize.disconnect();cleanup?.();
      requestFrame.current=null;
      map.remove();mapRef.current=null;
    };
  },[]);
  const layer=base==='no-webgl'?'no-webgl':frame?.url===imageUrl?frame.status:'loading';
  const problem=base==='no-webgl'?'The map needs WebGL. You can still review the timeline.'
    : base==='failed'?'Basemap unavailable.':layer==='failed'?'Forecast layer unavailable.':'';
  return <>
    <div ref={container} className="tropo-map" data-frame={layer} data-basemap={base}
      aria-busy={!problem&&(layer==='loading'||base==='loading')} aria-label="Tropospheric ducting forecast map"/>
    {problem ? <div role="alert" className="forecast-map-state">
      <span>{problem}</span>
      {layer==='failed'&&base!=='failed'
        ? <button type="button" onClick={()=>requestFrame.current?.()}>Retry layer</button>
        : <button type="button" onClick={retry}>Retry map</button>}
    </div> : base==='loading' ? <div role="status" className="forecast-map-state">Loading forecast map…</div>
      : layer==='loading' ? <div className="forecast-map-state forecast-map-wait">Loading forecast layer…</div>
      : base==='fallback' && <div className="forecast-map-state">Outline map</div>}
  </>;
}
