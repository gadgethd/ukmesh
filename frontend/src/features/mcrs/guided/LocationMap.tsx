import { useEffect, useRef, useState } from 'react';
import { EmbeddedMap } from '../../../components/Map/EmbeddedMap.js';
import { Marker, NavigationControl, type Map, type MapMouseEvent } from '../../../components/Map/maplibre.js';
import { coordinate } from './radio.js';

const picker={featureLayers:[] as const};
const initialView={lat:54.65,lon:-3.4,zoom:4,minZoom:3};

export default function LocationMap({latitude,longitude,change}:{
  latitude:string;longitude:string;change:(latitude:string,longitude:string)=>void;
}) {
  const [map,ready]=useState<Map|null>(null);
  const marker=useRef<Marker|null>(null);
  const latest=useRef(change);
  latest.current=change;
  useEffect(()=>{
    if (!map) return;
    const control=new NavigationControl({showCompass:false});
    map.addControl(control,'top-right');
    const place=(event:MapMouseEvent)=>{
      const point=event.lngLat.wrap();
      latest.current(coordinate(point.lat),coordinate(point.lng));
    };
    map.on('click',place);
    map.getCanvas().style.cursor='crosshair';
    map.fitBounds([[-8.4,49.7],[2.2,60.95]],{duration:0,padding:14});
    const element=document.createElement('div');
    element.className='guided-pin';
    element.setAttribute('title','Drag to move the public pin');
    const pin=new Marker({element,draggable:true,anchor:'bottom'});
    const moved=()=>{
      const point=pin.getLngLat().wrap();
      latest.current(coordinate(point.lat),coordinate(point.lng));
    };
    pin.on('dragend',moved);
    marker.current=pin;
    return ()=>{
      pin.off('dragend',moved);
      pin.remove();
      marker.current=null;
      map.off('click',place);
      if (map.hasControl(control)) map.removeControl(control);
    };
  },[map]);
  useEffect(()=>{
    const pin=marker.current;
    const lat=Number(latitude),lon=Number(longitude);
    if (!map || !pin) return;
    if (!latitude || !longitude || !(Math.abs(lat)<=90 && Math.abs(lon)<=180)) { pin.remove(); return; }
    pin.setLngLat([lon,lat]).addTo(map);
    if (!map.getBounds().contains([lon,lat])) map.jumpTo({center:[lon,lat]});
  },[map,latitude,longitude]);
  return <aside className="guided-map" aria-label="Choose a public location">
    <div><EmbeddedMap {...picker} scopeKey="repeater-location" initialView={initialView} onMapReady={ready}/></div>
    <p>Anyone can see this pin. Choose a nearby landmark or approximate location to keep your home address private.</p>
  </aside>;
}
