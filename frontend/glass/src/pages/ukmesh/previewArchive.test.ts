import assert from 'node:assert/strict';
import test from 'node:test';
import {adjacency,bridges,nodes,links} from './archivedTopology.js';
import {filterAreas,regions} from './archivedRegions.js';
import {byBookmark,directory,matchRecords} from './publicDirectory.js';
import {isPublicRepeater} from './publicRepeater.js';
import latest from './recent-records.json';
import homeRegions from './home-regions.json';
import density from './density.json';
import traffic from './network-hourly.json';
import forecast from './weather/index.json';

const deployed = !!process.env.UKMESH_GLASS_ARCHIVE;

test('public archive map and repeater directory agree, including previously saved links',()=>{
  assert.equal(directory.length,deployed ? 647 : 16);
  assert.equal(byBookmark.size,directory.length);
  assert.equal(directory.length,density.reduce((n,cell)=>n+cell[2],0));
  for(const item of latest) assert.equal(item.name,byBookmark.get(item.index)?.name);
  assert.equal(byBookmark.get(346),undefined);
  if (deployed) {
    assert.equal(byBookmark.get(3)?.name,'Stockport');
    assert.equal(matchRecords('Glas  CEfn')[0]?.name,'Cefn Glas Repeater');
  } else assert.equal(matchRecords('relay  16')[0]?.name,'Example relay 16');
  for(const site of directory){
    assert.equal(site.counts.length,12);
    assert.ok(site.counts.every(n=>Number.isInteger(n)&&n>=0));
    assert.ok(site.total>0);
  }
});

test('only public repeater data, with no radio identifiers, is exported',()=>{
  for(const site of [...directory,...nodes]){
    assert.ok(isPublicRepeater({name:site.name,role:2}));
    assert.doesNotMatch(JSON.stringify(site),/[0-9a-f]{32,}/i);
  }
  for(const name of ['🚫','test observer','OBS_15','MQTT','replay','SITE-OBS','Private']){
    assert.equal(isPublicRepeater({name,role:2}),false);
  }
  assert.equal(isPublicRepeater({name:'Test',role:1}),false);
});

test('Home ranks the same named packet totals as Regions without bundling area coordinates', () => {
  const expected = regions.map(({ name, packetsTotal }) => ({ name, packetsTotal }))
    .sort((a,b) => b.packetsTotal - a.packetsTotal).slice(0,10);
  assert.deepEqual(homeRegions, expected);
});

test('region cells, traffic classifications and membership thresholds agree',()=>{
  const rows=filterAreas(undefined,'all','all');
  if (deployed) {
  assert.equal(regions.length,10);
  assert.equal(regions.filter(r=>r.footprint?.length).length,8);
  assert.equal(rows.length,792);
  assert.equal(filterAreas(undefined,'members','all').length,66);
  assert.equal(filterAreas(undefined,'shared','all').length,43);
  assert.equal(filterAreas('eng-ne','members','all').length,36);
  assert.equal(filterAreas(undefined,'all','other').length,477);
  } else assert.equal(rows.length,16);
  assert.equal(rows.length,(['scoped','both','other'] as const).reduce((n,key)=>n+filterAreas(undefined,'all',key).length,0));
  for(const region of regions){
    assert.ok(Array.isArray(region.footprint));
    assert.ok(region.packetsTotal >= 4);
    assert.ok(region.members.every(m=>m.packets>=3 && m.packets*10>=region.packetsTotal));
  }
});

test('network links use distinct located repeaters with independent bridge verification',()=>{
  assert.equal(links.length,deployed ? 667 : 15);
  assert.equal(nodes.length,deployed ? 342 : 16);
  for(const link of links){
    assert.ok(link.observations>=4);
    assert.equal(adjacency[Number(link.source)].get(Number(link.target)),link.observations);
    assert.equal(adjacency[Number(link.target)].get(Number(link.source)),link.observations);
  }
  function components(skip=-1) {
    const seen=new Set<number>([skip]);
    let n=0;
    for(const start of adjacency.keys()) {
      if(seen.has(start)) continue;
      n++;
      const queue=[start];
      seen.add(start);
      for(const k of queue) for(const peer of adjacency[k].keys()) {
        if(!seen.has(peer)){queue.push(peer);seen.add(peer)}
      }
    }
    return n;
  }
  const base=components();
  for(const index of adjacency.keys()) assert.equal(bridges.has(String(index)),components(index)>base);
});

test('archive has contiguous hourly totals and 41 successive forecast images',()=>{
  assert.equal(traffic.length,24);
  assert.equal(traffic.reduce((n,row)=>n+row.count,0),254198);
  assert.equal(forecast.steps.length,41);
  for(const [i,row] of traffic.entries()) assert.equal(Date.parse(row.hour)-Date.parse(traffic[0].hour),3600000*i);
  for(const [i,step] of forecast.steps.entries()) assert.equal(Date.parse(step.valid)-Date.parse(forecast.run),10800000*i);
});
