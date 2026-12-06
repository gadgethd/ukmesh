import http from 'node:http';

export function createApiHttpServer(handler: http.RequestListener): http.Server {
  return http.createServer({
    keepAliveTimeout: 5_000,
    // Give a proxy time to retire a connection after the advertised lease,
    // including when its event loop is busy at the idle boundary.
    keepAliveTimeoutBuffer: 5_000,
  }, handler);
}
