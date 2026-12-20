import original from './records.json';
import others from './repeater-directory.json';

export type RecordSite = Omit<typeof original[number], 'id'>;
export const totalReceptions=(site:RecordSite)=>site.counts.reduce((sum,value)=>sum+value,0);
// Preserve bookmarks even if an entry is withdrawn.
export const directory=[...original,...others].map(({id,...site})=>({...site,index:id,total:totalReceptions(site)}));
export const byBookmark=new Map(directory.map(site=>[site.index,site]));
export const byLastHeard=directory.slice().sort((a,b)=>b.lastHeard.localeCompare(a.lastHeard)||b.total-a.total||a.name.localeCompare(b.name,'en-GB'));
export const byName=directory.slice().sort((a,b)=>a.name.localeCompare(b.name,'en-GB',{numeric:true}));
// A stable secondary order keeps equally active repeaters in last-heard order.
export const byReceptions=byLastHeard.slice().sort((a,b)=>b.total-a.total);
export const directoryOrder = {time:byLastHeard, name:byName, receptions:byReceptions};
export type DirectoryOrder = keyof typeof directoryOrder;

// The directory landing page can suggest a site. A bookmark must match exactly,
// even when the original record has since been withdrawn.
export function resolveRecord(params: URLSearchParams) {
  const ids = params.getAll('record');
  if (!ids.length) return params.size === 0 ? byLastHeard[0] : undefined;
  if (ids.length !== 1 || params.has('node') || !/^(0|[1-9]\d*)$/.test(ids[0])) return undefined;
  const id = Number(ids[0]);
  return Number.isSafeInteger(id) ? byBookmark.get(id) : undefined;
}

export const matchRecords=(query:string,list=byLastHeard)=>{
  const parts=query.trim().toLowerCase().split(/\s+/);
  return query.trim()?list.filter(row=>parts.every(part=>row.name.toLowerCase().includes(part))):list;
};
