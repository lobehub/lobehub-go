/**
 * Records the HTTP request LobeHub's TypeScript runtime sends for each call, as
 * the reference for internal/provider. Nothing leaves this process.
 *
 *   tsx scripts/record-requests.mts <lobehub checkout> <calls.jsonl> <blob directory> > requests.jsonl
 */
import { readFileSync } from 'node:fs';
import { registerHooks } from 'node:module';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const [root, input, blobs] = process.argv.slice(2);
if (!blobs) throw new Error('usage: record-requests.mts <lobehub checkout> <calls.jsonl> <blobs>');
const load = (file: string) => import(pathToFileURL(path.resolve(root, file)).href);

interface Media {
  blob: string;
  mimeType: string;
}
let assets: Record<string, { sent?: Media; source?: Media }> = {};
const read = (media: Media) => readFileSync(path.join(blobs, media.blob));

const state = globalThis as any;
state.recordDownload = async (url: string) => {
  const source = assets[url]?.source;
  if (!source) throw new Error(`no asset for ${url}`);
  return new Response(read(source), { headers: { 'content-type': source.mimeType } });
};
registerHooks({
  resolve: (specifier, context, next) =>
    specifier === '@lobechat/ssrf-safe-fetch'
      ? { shortCircuit: true, url: new URL('offline-fetch.cts', import.meta.url).href }
      : next(specifier, context),
});

let captured: any;
globalThis.fetch = (async (target: any, init: any) => {
  const request = target instanceof Request ? target : undefined;
  const headers: Record<string, string> = {};
  new Headers(init?.headers ?? request?.headers).forEach((value, name) => {
    if (!name.startsWith('x-stainless-')) headers[name] = value;
  });
  const body = init?.body ?? (request ? await request.text() : undefined);
  captured ??= {
    body: typeof body === 'string' ? body : Buffer.from(body ?? '').toString('utf8'),
    headers,
    method: init?.method ?? request?.method ?? 'GET',
    url: String(request?.url ?? target),
  };
  return new Response('{"error":{"message":"recorded","type":"invalid_request_error"}}', {
    headers: { 'content-type': 'application/json' },
    status: 400,
  });
}) as typeof fetch;

// The runtime logs the failures this script causes.
console.log = console.warn = console.error = console.info = console.debug = () => {};

const { baseRuntimeMap } = await load(
  'packages/model-runtime/src/core/RouterRuntime/baseRuntimeMap.ts',
);
const { ModelRuntime } = await load('packages/model-runtime/src/core/ModelRuntime.ts');
const { setInlineImageNormalizer } = await load(
  'packages/model-runtime/src/core/contextBuilders/inlineImageBudget.ts',
);
const { createHash } = await import('node:crypto');
setInlineImageNormalizer(async (image: { base64: string; mimeType: string }) => {
  const raw = Buffer.from(image.base64, 'base64');
  const digest = createHash('sha256').update(raw).digest('hex');
  const asset =
    assets[`sha256:${digest}`] ??
    Object.values(assets).find(({ source }) => source && read(source).equals(raw));
  if (!asset?.sent) return image;
  return { base64: read(asset.sent).toString('base64'), mimeType: asset.sent.mimeType };
});

const ENV = new Set<string>();
for (const line of readFileSync(input, 'utf8').split('\n')) {
  if (!line) continue;
  const call = JSON.parse(line);
  assets = call.assets ?? {};
  for (const name of ENV) delete process.env[name];
  for (const [name, value] of Object.entries(call.env ?? {})) {
    ENV.add(name);
    if (typeof value === 'string') process.env[name] = value;
    else delete process.env[name];
  }
  captured = undefined;
  let error: any;
  try {
    const Runtime = (baseRuntimeMap as any)[call.route.apiType];
    const runtime = new Runtime({
      ...call.route.options,
      apiKey: 'offline',
      id: call.route.provider,
    });
    const activation = call.options?.toolActivationContext;
    await new ModelRuntime(runtime).chat(call.payload, {
      ...call.options,
      ...(activation && { getToolActivationContext: async () => activation }),
    });
  } catch (cause) {
    error = cause;
  }
  process.stdout.write(
    JSON.stringify({
      name: call.name,
      ...(captured
        ? { request: captured }
        : { refused: error?.errorType ?? String(error?.message ?? error) }),
    }) + '\n',
  );
}
