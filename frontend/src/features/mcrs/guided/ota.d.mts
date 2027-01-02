import type { Board } from '../firmware.js';
import type { Release } from '../release.mjs';
type Device={board:Board;build:string};
type Esp=typeof import('./esp.mjs');
export type Progress=(phase:'connect'|'layout'|'write'|'readback'|'activate',percent?:number)=>void;
export function planUpdate(metadata:Uint8Array):{selected:number;target:number;selector:number;record:Uint8Array};
export function canUpgrade(installed:Device,catalog:Release):boolean;
export function installUpgrade(port:SerialPort,installed:Device,catalog:Release,data:Uint8Array,esp:Esp,progress:Progress,manual?:boolean):Promise<void>;
export function flashSetup(port:SerialPort,board:Board,build:string,data:Uint8Array,esp:Esp,progress:Progress):Promise<void>;
