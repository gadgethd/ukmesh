import assert from 'node:assert/strict';
import test from 'node:test';
import { buildRegionAreasGeoJSON } from '../../components/Map/regionOverlay.js';
import { regions, scopeEvidence, type AreaStatus } from './archivedRegions.js';
import { defaultRegionFilters, regionFilters, regionSearch } from './regionFilters.js';

const archive = !!process.env.UKMESH_GLASS_ARCHIVE;
const first = regions[0].name;

test('packet totals do not count a packet twice when several areas forwarded it', () => {
  const all = scopeEvidence(undefined, 'members', 'all');
  assert.equal(all.packets, archive ? 3307 : 40);
  assert.equal(all.areaTotal, archive ? 66 : 16);
  assert.equal(new Set(all.areas.map(area => area.nodeId)).size, all.areaTotal);
  assert.equal(scopeEvidence(undefined, 'shared', 'all').areas.length, archive ? 43 : 0);
  for (const region of regions) {
    const scoped = scopeEvidence(region, 'members', 'scoped');
    const mixed = scopeEvidence(region, 'members', 'both');
    assert.equal(scoped.packets, region.packetsTotal);
    assert.equal(mixed.packets, scoped.packets);
    assert.equal(scoped.areaTotal, scoped.areas.length + mixed.areas.length);
  }
  if (!archive) return;
  const sco = regions.find(region => region.name === 'sco');
  const ne = regions.find(region => region.name === 'eng-ne');
  assert.ok(sco && ne);
  assert.equal(sco.members.filter(area => ne.members.some(other => other.nodeId === area.nodeId)).length, 27);
  for (const [region, total, denominator] of [[sco,1223,34],[ne,474,36]] as const) {
    const result = scopeEvidence(region, 'members', 'scoped');
    assert.deepEqual([result.packets,result.areas.length,result.areaTotal], [total,30,denominator]);
    assert.equal(scopeEvidence(region,'shared','scoped').areaTotal, denominator);
  }
  for (const [name,packets,areas] of [['wls',4,5],['sheffield',5,1]] as const) {
    const region = regions.find(row => row.name === name);
    assert.ok(region);
    assert.equal(region.packetsTotal,packets);
    assert.equal(scopeEvidence(region,'members','all').areas.length,areas);
    assert.deepEqual(buildRegionAreasGeoJSON(regions,name).features,[]);
  }
});

test('all layer combinations and valid traffic filters round-trip through region and reset', () => {
  for (const shapes of [true,false]) for (const points of [true,false]) {
    for (const status of ['all','scoped','both'] as AreaStatus[]) {
      const query = new URLSearchParams('keep=1');
      const filters = { ...defaultRegionFilters, region:first, role:'shared' as const, status, shapes, points };
      const link = regionSearch(query, filters);
      assert.deepEqual(regionFilters(link), {filters,notice:''});
      const changed = regionFilters(link, {region:''});
      assert.deepEqual(changed.filters, {...filters,region:''});
      assert.equal(regionSearch(link,defaultRegionFilters).toString(),'keep=1');
    }
  }
});

test('explain incompatible choices and retain compatible ones', () => {
  const query = new URLSearchParams('areas=all&traffic=other&layers=points');
  const selected = regionFilters(query, {region:first});
  assert.deepEqual(selected.filters, {...defaultRegionFilters, region:first, shapes:false});
  assert.match(selected.notice,/Unscoped only/);
  assert.equal(regionFilters(query).filters.status,'other');
  assert.equal(regionFilters(query,{ role:'shared' }).filters.status,'all');
  query.set('traffic','both');
  const mixed = regionFilters(query,{region:first});
  assert.equal(mixed.filters.status,'both');
  assert.match(mixed.notice,/single region/);
  const bad = new URLSearchParams('region=bogus&areas=toString&traffic=constructor&layers=invalid');
  assert.deepEqual(regionFilters(bad).filters, defaultRegionFilters);
});
