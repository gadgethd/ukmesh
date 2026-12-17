import archive from './repeater-paths.json';
export const nodes = archive.nodes.map((n,i)=>({...n,nodeId:String(i),degree:0,observations:0}));
export const adjacency = nodes.map(()=>new Map<number,number>());
export const links = archive.edges.map(edge=>{
  const [a,b,observations]=edge as [number,number,number];
  for (const [start,end] of [[a,b],[b,a]] as const) {
    adjacency[start]!.set(end,observations);
    nodes[start]!.degree++;
    nodes[start]!.observations+=observations;
  }
  return {source:String(a),target:String(b),observations,strongObservations:observations,pathLossDb:null,lastObserved:'2026-11-10'};
});

// Articulation points in this undirected sample only. A branch with no
// back edge to an ancestor depends on its parent to reach the rest.
export const bridges = new Set<string>();
const seen = new Map<number,number>();
function visit(id:number,parent=-1):number {
  const order = seen.size;
  seen.set(id,order);
  let earliest=order, branches=0;
  for (const peer of adjacency[id]!.keys()) {
    if (peer===parent) continue;
    if (seen.has(peer)) earliest=Math.min(earliest,seen.get(peer)!);
    else {
      branches++;
      const low=visit(peer,id);
      earliest=Math.min(earliest,low);
      if (parent!==-1 && low>=order) bridges.add(String(id));
    }
  }
  if(parent===-1 && branches>1) bridges.add(String(id));
  return earliest;
}
nodes.forEach((_,i)=>{if(!seen.has(i)) visit(i)});
