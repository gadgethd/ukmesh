import { unitedKingdom } from './ukBoundary.generated.js';

export const project = (lat: number, lon: number) => [(lon + 6.9) * 43, (56.3 - lat) * 70];
// Fit every GBR polygon including Rockall, with the main island group centred.
export const locatorViewBox = [-308, -330, 916, 792];

export const inUnitedKingdom = unitedKingdom.contains;
