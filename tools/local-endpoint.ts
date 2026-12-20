// Keep local contract probes on a literal loopback socket, with no DNS or redirect authority.
export function localEndpoint(raw: string) {
  const port = /^https?:\/\/127\.0\.0\.1:([1-9]\d{3,4})$/.exec(raw)?.[1];
  if (!port || Number(port) < 1024 || Number(port) > 65535 || raw.endsWith('\n'))
    throw new Error('LOCAL_ENDPOINT_REQUIRED');
  return raw;
}
