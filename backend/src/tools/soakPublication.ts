import { renameSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { summarizeSoakReadLatency } from './soakReadSchedule.js';
import { socketFailureDetails } from './soakSocket.js';

/** Old standalone invocations work; only a caller's own nonce can be trusted. */
export function soakInvocationToken(value: string | undefined): string {
  const token=value??randomUUID();
  if(!/^(?:[a-f0-9]{32}|[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})$/i.test(token)) {
    throw new Error('--invocation-token must be a UUID');
  }
  return token;
}

type SocketProgress = {
  format: string;
  received: number;
  duplicates: number;
  outOfOrder: number;
  errors: number;
  unexpectedCloses: number;
  auxiliaryReceived?: number;
  auxiliaryDuplicates?: number;
};

/** The final phase receipts are the release gates. A killed run keeps the last
 * observed counters without treating packets still in transit as missing. */
export function writeSoakSocketProgress(directory: string, invocationToken: string, planned: number,
  acknowledged: number, publishErrors: number, sockets: readonly SocketProgress[],
  http?: { scheduled: number; attempted: number; reads: Parameters<typeof summarizeSoakReadLatency>[0] }): void {
  const file = path.join(directory, 'socket-progress.json');
  const receipt = { version: 1, phase: 'publication-progress', at: new Date().toISOString(),
    invocationToken, planned, acknowledged, publishErrors, sockets: sockets.map(socket => ({
      format: socket.format, received: socket.received, duplicates: socket.duplicates,
      outOfOrder: socket.outOfOrder, errors: socket.errors, unexpectedCloses: socket.unexpectedCloses,
      auxiliaryReceived: socket.auxiliaryReceived, auxiliaryDuplicates: socket.auxiliaryDuplicates,
    })),
    ...(http && { http: {
      demand: { scheduled: http.scheduled, attempted: http.attempted, completed: http.reads.length },
      latency: summarizeSoakReadLatency(http.reads),
    } }),
  };
  writeFileSync(file + '.tmp', JSON.stringify(receipt) + '\n', { mode: 0o600 });
  renameSync(file + '.tmp', file);
}

/** A zero ACK count is not proof of no publication. Latch before either call. */
export class SoakPublication {
  publicationStarted=false;
  ackPublished:number|null=0;
  auxiliaryPublished:number|null=0;
  stage='input-validation';
  readonly completedPhases: Partial<Record<'publication' | 'delivery' | 'drain' | 'reconciliation', Record<string, unknown>>> = {};

  complete(phase: keyof SoakPublication['completedPhases'], details: Record<string, unknown>) {
    if (this.completedPhases[phase]) throw new Error('soak phase already recorded');
    const receipt = { ...details, version: 1, phase };
    this.completedPhases[phase] = receipt;
    return receipt;
  }

  begin(): void {
    this.publicationStarted=true;this.ackPublished=null;this.auxiliaryPublished=null;this.stage='publication';
  }

  failure(context:Record<string,unknown>,error:unknown) {
    return {...context,version:1,passed:false,phase:this.publicationStarted?'publication':'pre-publication',
      publicationStarted:this.publicationStarted,ackPublished:this.ackPublished,
      auxiliaryPublished:this.auxiliaryPublished,stage:this.stage,completedPhases:this.completedPhases,
      error:{name:error instanceof Error?error.name:'Error',message:error instanceof Error?error.message:String(error),
        ...(error&&typeof error==='object'&&'code' in error?{code:String(error.code)}:{}),...socketFailureDetails(error)}};
  }
}
