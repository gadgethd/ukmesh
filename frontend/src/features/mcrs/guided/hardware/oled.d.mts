import type { Peek } from '../console.mjs';
export type Display = { name:string; prefix:string; packets:string; battery:string };
export function displayRows(data: Display,version:string): string;
export function readDisplay(peek: Peek, key: string, name?:string): Promise<Display>;
