import 'maplibre-gl/dist/maplibre-gl.css';
import {useEffect,useRef,useState} from 'react';
import type {ImageSource,Map as MapLibreMap,StyleSpecification} from 'maplibre-gl';
import {Map,NavigationControl} from './maplibre.js';
import {buildFallbackStyle,loadFallbackCities,installFallbackMarkers,FALLBACK_RASTER_SOURCE_ID} from './basemapFallback.js';
import type {TropoBounds} from '../../pages/tropoModel.js';

type Props={bounds:TropoBounds;imageUrl:string;opacity:number};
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

export function TropoMap({bounds,imageUrl,opacity}:Props) {
  const container=useRef<HTMLDivElement>(null);
  const mapRef=useRef<MapLibreMap|null>(null);
  const [ready,loaded]=useState(0);
  const [error,failed]=useState(false);
  const latest=useRef({bounds,imageUrl,opacity});
  latest.current={bounds,imageUrl,opacity};
  useEffect(()=>{
    const el=container.current!;
    const map=new Map({container:el,style:forecastStyle(),center:[-3.6,55],zoom:5,minZoom:3,maxZoom:10,
      dragRotate:false,pitchWithRotate:false,maxPitch:0,renderWorldCopies:false,attributionControl:{compact:true}});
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
    function offline(){
      if(fallback||!alive)return;
      fallback=true;
      const style=buildFallbackStyle('dark');
      delete style.sources[FALLBACK_RASTER_SOURCE_ID];
      style.layers=style.layers.filter(l=>l.id!==FALLBACK_RASTER_SOURCE_ID);
      map.setStyle(style,{diff:false});
      void loadFallbackCities().then(cities=>{
        if(alive)cleanup=installFallbackMarkers(map,{type:'FeatureCollection',features:cities.features.filter(c=>c.properties?.rank===0)});
      }).catch(()=>{});
    }
    const timer=setTimeout(()=>{if(!map.isSourceLoaded('openmaptiles'))offline()},9500);
    map.on('sourcedata',e=>{if(e.sourceId==='openmaptiles'&&e.isSourceLoaded)clearTimeout(timer)});
    map.on('error',event=>{
      const e=event as typeof event & {sourceId?:string;tile?:unknown};
      if(e.sourceId==='openmaptiles'&&!e.tile){clearTimeout(timer);offline()}
      if(e.sourceId==='tropo')failed(true);
    });
    map.on('style.load',()=>{
      const frame=latest.current;
      map.addSource('tropo',{type:'image',url:frame.imageUrl,coordinates:corners(frame.bounds)});
      map.addLayer({id:'tropo',type:'raster',source:'tropo',paint:{'raster-opacity':frame.opacity,
        'raster-fade-duration':0,'raster-resampling':'linear'}},fallback?'fallback-coast':'coast');
      loaded(v=>v+1);
    });
    return ()=>{
      alive=false;clearTimeout(timer);resize.disconnect();cleanup?.();
      map.remove();mapRef.current=null;
    };
  },[]);
  useEffect(()=>{
    const map=mapRef.current;
    if(!ready||!map)return;
    const source=map.getSource('tropo') as ImageSource|undefined;
    failed(false);
    if(source && source.url!==imageUrl)source.updateImage({url:imageUrl,coordinates:corners(bounds)});
  },[ready,imageUrl,bounds]);
  useEffect(()=>{
    if(ready&&mapRef.current?.getLayer('tropo'))mapRef.current.setPaintProperty('tropo','raster-opacity',opacity);
  },[opacity,ready]);
  return <>
    <div ref={container} className="tropo-map" aria-label="Tropospheric ducting forecast map"/>
    {error&&<div role="alert" className="forecast-error">Forecast layer unavailable</div>}
  </>;
}
