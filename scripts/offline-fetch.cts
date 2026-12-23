// Replaces @lobechat/ssrf-safe-fetch in record-requests.mts: media comes from
// the recorded assets, never from the network.
export const ssrfSafeFetch = (url: unknown, init?: unknown) =>
  (globalThis as any).recordDownload(String(url), init);
export const createSsrfSafeFetch = () => ssrfSafeFetch;
export const createSsrfSafeDispatcher = () => undefined;
export const validateSsrfAddress = () => undefined;
export const findSSRFBlockedError = () => undefined;
export const isSSRFBlockedError = () => false;
export class SSRFBlockedError extends Error {}
