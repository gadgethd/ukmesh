import { RadioWorkspace } from './RadioWorkspace.js';
import { ToolFrame } from './ToolFrame.js';

export default function HopReachPage() {
  return <RadioWorkspace tool="planning"><ToolFrame title="HopReach coverage and planning" heading="HopReach"
    src="/tools/hopreach/?embed=1" fullViewUrl="/tools/hopreach/" /></RadioWorkspace>;
}
