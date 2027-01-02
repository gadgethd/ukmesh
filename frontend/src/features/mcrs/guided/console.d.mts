type Match=(line:string)=>boolean;
export type Command=(message:string,match:Match,label:string,readback?:{key:string;value:string})=>Promise<string>;
export type Peek=(message:'get name'|'status',match:Match)=>Promise<string|null>;
export function validText(value:string,min:number,max:number):boolean;
export function withConsole<T>(port:SerialPort,run:(command:Command,peek:Peek)=>Promise<T>, timeoutMs?:number,signal?:AbortSignal):Promise<T>;
