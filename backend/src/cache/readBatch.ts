type PendingRead<T> = {
  value: Promise<T>;
  reject: (reason: unknown) => void;
  waiters: number;
  expediteAt: number;
  dispatch: () => void;
  timer: ReturnType<typeof setTimeout>;
};
const MAX_PENDING_READ_KEYS = 64;
const READ_ADMISSION_MS = 4;

/** Share only reads not yet dispatched. The projection defines caller ownership:
 * clone mutable values, or retain an immutable representation. */
export function createReadBatcher<T>(copy: (value: T) => T, admissionMs = READ_ADMISSION_MS): {
  run: (key: string, load: () => Promise<T>, expediteAt?: number) => Promise<T>;
  close: () => void;
} {
  const pending = new Map<string, PendingRead<T>>();
  let closed = false;
  function join(entry: PendingRead<T>): Promise<T> {
    if (++entry.waiters === entry.expediteAt) setImmediate(entry.dispatch).unref();
    return entry.value.then(copy);
  }
  return {
    run(key, load, expediteAt = Infinity) {
      if (closed) return Promise.reject(new Error('READ_BATCH_CLOSED'));
      const existing = pending.get(key);
      if (existing) return join(existing);
      if (pending.size >= MAX_PENDING_READ_KEYS) {
        try { return load().then(copy); }
        catch (error) { return Promise.reject(error); }
      }
      let resolve!: (value: T | PromiseLike<T>) => void;
      let reject!: (reason: unknown) => void;
      const value = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
      function dispatch() {
        if (pending.get(key) !== entry) return;
        pending.delete(key);
        clearTimeout(entry.timer);
        try { resolve(load()); }
        catch (error) { reject(error); }
      }
      const entry: PendingRead<T> = {
        value, reject, waiters: 0, expediteAt, dispatch,
        timer: setTimeout(dispatch, admissionMs),
      };
      pending.set(key, entry);
      return join(entry);
    },
    close() {
      closed = true;
      for (const entry of pending.values()) {
        clearTimeout(entry.timer);
        entry.reject(new Error('READ_BATCH_CLOSED'));
      }
      pending.clear();
    },
  };
}
