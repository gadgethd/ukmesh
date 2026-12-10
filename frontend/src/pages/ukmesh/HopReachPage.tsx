import { useSearchParams } from 'react-router';
import { ToolFrame } from './ToolFrame.js';

const shareId = /^[0-9a-f]{32}$/;

export function hopReachFrameSource(search: URLSearchParams) {
  const params = new URLSearchParams({ embed: '1' });
  const plan = search.get('plan');
  if (plan && search.getAll('plan').length === 1 && shareId.test(plan)) params.set('plan', plan);
  return '/tools/hopreach/?' + params.toString();
}

export default function HopReachPage() {
  const [search] = useSearchParams();
  return <ToolFrame title="HopReach coverage and planning" heading="HopReach" src={hopReachFrameSource(search)} />;
}
