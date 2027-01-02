export class SetupError extends Error {
  constructor(message: string,recovery?:'verify'|'keys'|'reset'|'unsupported'|'network'|'profile');
  recovery?:string;
}
export function wait(ms:number):Promise<void>;
export function restart(port:SerialPort):Promise<void>;
