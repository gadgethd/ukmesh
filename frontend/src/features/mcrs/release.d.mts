export const boards: readonly [
  {readonly id:'heltec-v4'; readonly name:'Heltec WiFi LoRa 32 V4'; readonly model:'Heltec V4'; readonly flashSize:'16MB'},
  {readonly id:'heltec-v3'; readonly name:'Heltec WiFi LoRa 32 V3'; readonly model:'Heltec V3'; readonly flashSize:'8MB'},
  {readonly id:'heltec-wsl3'; readonly name:'Heltec Wireless Stick Lite V3'; readonly model:'Heltec Wireless Stick Lite V3'; readonly flashSize:'8MB'}
];
type Board=typeof boards[number];
export type Release = {
  version:string; build:string; commit:string; brokerVerification:true; usbEnrollment:true;
  layoutSha256:string; format:'esp32s3-app';
  images:Record<Board['id'],{model:string;bytes:number;sha256:string}>;
};
export const tableHash:string;
export const reviewedDigests:readonly string[];
export const slotSize:number;
export const probeSize:number;
export function releaseNumber(version:string):string|null;
export function compareVersions(a:string,b:string):number;
export function validCatalog(value:unknown):value is Release;
export function isReviewed(catalog:unknown):Promise<boolean>;
export function sha256(bytes:Uint8Array):Promise<string>;
export function matchesApp(header:Uint8Array,board:Board,build:string):boolean;
export function verifyUpgrade(data:Uint8Array,board:Board,catalog:Release):Promise<boolean>;
