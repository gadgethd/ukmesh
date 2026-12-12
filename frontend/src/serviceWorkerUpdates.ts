// The worker caches a network-first HTML shell and content-addressed assets.
// Page builds do not require a worker update. Let the browser retire old
// workers when their clients close so active sessions keep their document.
export async function registerServiceWorker(container = globalThis.navigator?.serviceWorker): Promise<void> {
  try {
    await container?.register('/sw.js', { type: 'module', updateViaCache: 'none' });
  } catch {
    // Offline startup and privacy modes may disable service workers.
  }
}
