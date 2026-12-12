import { useSearchParams } from 'react-router';
import { validRegionName } from '../../utils/regionUrlState.js';
import { ToolFrame } from './ToolFrame.js';

const toolPath = '/tools/health-check';
const uuid = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;

export default function HealthCheckPage() {
  const [params] = useSearchParams();
  const check = params.get('check');
  const selection = new URLSearchParams();
  const node = params.get('node');
  if (node && params.getAll('node').length === 1 && /^[a-f\d]{64}$/i.test(node)) selection.set('node', node);
  const region = params.get('region');
  if (region && params.getAll('region').length === 1 && validRegionName(region)) selection.set('region', region);
  const src = check && uuid.test(check) ? `${toolPath}/share/${check}`
    : `${toolPath}/app${selection.size ? '?' + selection : ''}`;
  return <ToolFrame title="UK Mesh Health Check" heading="Health Check" src={src} fullViewUrl={false} />;
}
