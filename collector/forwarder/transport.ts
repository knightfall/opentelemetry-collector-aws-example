import { Agent, request as httpsRequest } from 'node:https';
import type { IncomingMessage } from 'node:http';
import { limits, TlsFailure, type Transport, type UpstreamResponse } from './relay.js';
import type { Target } from './url.js';

export function httpsTransport(target: Target) {
  const agent = new Agent({
    keepAlive: true,
    maxSockets: limits.parallel,
    maxFreeSockets: 4,
    timeout: limits.deadline,
    rejectUnauthorized: true,
    minVersion: 'TLSv1.2',
    servername: target.host,
    ...(target.caPem && { ca: target.caPem }),
  });
  const send: Transport = ({ path, headers, body }) =>
    new Promise<UpstreamResponse>((resolve, reject) => {
      let response: IncomingMessage | undefined;
      let done = false;
      const request = httpsRequest({
        host: target.host,
        port: target.port,
        path,
        method: 'POST',
        agent,
        headers,
        maxHeaderSize: 16384,
        rejectUnauthorized: true,
        servername: target.host,
      });
      const timer = setTimeout(() => {
        finish(true);
        request.destroy();
      }, limits.deadline);
      const chunks: Buffer[] = [];
      let received = 0;
      function finish(incomplete: boolean, error?: NodeJS.ErrnoException) {
        if (done) return;
        done = true;
        clearTimeout(timer);
        if (response?.statusCode) {
          resolve({
            status: response.statusCode,
            headers: response.headers,
            body: Buffer.concat(chunks),
            incomplete,
          });
        } else {
          const tls = /CERT|TLS|SSL|SELF_SIGNED|UNABLE_TO_VERIFY|UNABLE_TO_GET_ISSUER/.test(
            error?.code ?? '',
          );
          reject(tls ? new TlsFailure() : new Error('Network unavailable'));
        }
      }
      request.on('error', (error) => finish(true, error));
      request.once('upgrade', (_res, socket) => {
        socket.destroy();
        finish(true);
      });
      request.once('response', (res) => {
        response = res;
        res.on('error', (error) => finish(true, error));
        res.on('aborted', () => finish(true));
        res.on('data', (chunk: Buffer) => {
          received += chunk.length;
          if (received > limits.response) {
            finish(true);
            res.destroy();
          } else chunks.push(chunk);
        });
        res.once('end', () => finish(!res.complete));
      });
      request.end(body);
    });
  return { send, close: () => agent.destroy() };
}
