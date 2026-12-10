import { useSearchParams } from 'react-router';
import { ToolFrame } from './ToolFrame.js';

const shareId = /^[0-9a-f]{32}$/;

function hopReachFrameSource(search: URLSearchParams, embed: boolean) {
  const params = new URLSearchParams();
  if (embed) params.set('embed', '1');
  const plan = search.get('plan');
  if (plan && search.getAll('plan').length === 1 && shareId.test(plan)) params.set('plan', plan);
  return params.size ? '/tools/hopreach/?' + params.toString() : '/tools/hopreach/';
}

export default function HopReachPage() {
  const [search] = useSearchParams();
  return <ToolFrame title="HopReach coverage and planning" heading="HopReach"
    src={hopReachFrameSource(search, true)} fullViewUrl={hopReachFrameSource(search, false)} />;
}
