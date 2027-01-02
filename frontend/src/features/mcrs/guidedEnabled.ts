import { hasMcrsFlasher } from '../../config/site.js';

export function hasGuidedFlasher() {
  return typeof __UKMESH_GUIDED_MCRS__ !== 'undefined' && __UKMESH_GUIDED_MCRS__ && hasMcrsFlasher();
}
