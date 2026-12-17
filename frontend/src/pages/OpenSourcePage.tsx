import { StaticDocument } from './StaticDocument.js';
import url from './content/open-source.html?url';

export function OpenSourcePage() {
  return <StaticDocument url={url} title="Open source" section="UK Mesh" />;
}
