/**
 * Generates model calls that reach the branches of the request conversion, to
 * compare internal/provider with the TypeScript runtime. The same seed gives
 * the same calls.
 *
 *   tsx scripts/generate-calls.mts <api type> <seed> <count> <blob directory> > calls.jsonl
 */
import { createHash } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';

const [api, seed, count, blobs] = process.argv.slice(2);
let state = Number(seed) >>> 0;
const random = () => {
  state = (state + 0x6d_2b_79_f5) >>> 0;
  let t = state;
  t = Math.imul(t ^ (t >>> 15), t | 1);
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
  return ((t ^ (t >>> 14)) >>> 0) / 4_294_967_296;
};
const chance = (p: number) => random() < p;
const pick = <T,>(items: readonly T[]): T => items[Math.floor(random() * items.length)];
const int = (max: number) => Math.floor(random() * max);

const stableDigest = (value: unknown) => {
  const canonical = (v: any): any =>
    Array.isArray(v)
      ? v.map(canonical)
      : v && typeof v === 'object'
        ? Object.fromEntries(
            Object.entries(v)
              .sort(([a], [b]) => a.localeCompare(b))
              .map(([k, x]) => [k, canonical(x)]),
          )
        : v;
  return createHash('sha256').update(JSON.stringify(canonical(value))).digest('hex');
};

// --- media -----------------------------------------------------------------
const files = readdirSync(blobs).filter((name) => /^[\da-f]{64}$/.test(name));
const manifest: { blob: string; mimeType: string; sent?: { blob: string; mimeType: string } }[] =
  JSON.parse(readFileSync(path.join(blobs, 'media.json'), 'utf8'));
for (const { blob } of manifest) if (!files.includes(blob)) throw new Error(`missing blob ${blob}`);

const TEXTS = [
  'hello', '', '  ', '\n', '你好，世界 🌍', 'a\ud83db', '\udc00', '<b>&"quoted"\\ \u2028\u2029\u0000\u007f',
  '  padded \u00a0', 'line\nline\r\n\ttab', '<runtime_context>x</runtime_context>', '\ufeffbom', 'e\u0301 é',
  'x'.repeat(300),
];
const text = () => pick(TEXTS);
const NAMES = ['search', 'read_file', 'lobe-web____crawl', 'run', 'Zeta', 'alpha', 'write'];

const SCHEMAS: any[] = [
  { properties: {}, type: 'object' },
  { properties: { '2': { type: 'string' }, '10': {}, q: { description: '查询', type: 'string' }, '1': true }, required: ['q'], type: 'object' },
  { anyOf: [{ required: ['a'] }, { required: ['b'] }], properties: { a: { $ref: '#/anyOf/0' }, b: { items: { $ref: '#/$defs/x' } } }, type: 'object' },
  { $defs: { x: { oneOf: [{ $ref: '#/oneOf/1' }, { $id: 'n', $ref: '#/oneOf' }] } }, oneOf: [{ type: 'object' }], if: { a: 1 }, else: false, type: 'object' },
  { allOf: [], type: 'object', properties: { n: { default: 1e21, maximum: 0.1, minimum: -0, multipleOf: 1e-7 } } },
  undefined, null,
  { type: ['object', 'null'], additionalProperties: { type: 'string' }, properties: { e: { const: 'k', enum: ['a', null, 3] }, long: { format: 'uri', type: 'string', minLength: 1 } } },
];
const tool = (name: string) => ({
  function: {
    ...(chance(0.8) && { description: text() }),
    name,
    parameters: pick(SCHEMAS),
    ...(chance(0.1) && { strict: true }),
  },
  type: 'function',
});

const makeCall = (index: number, models: readonly string[], routes: readonly any[]) => {
  const route = structuredClone(pick(routes));
  const assets: Record<string, any> = {};
  const image = () => {
    const kind = random();
    const media = pick(manifest);
    if (kind < 0.45) {
      const url = `https://files.test/${index}/${Object.keys(assets).length}.bin`;
      assets[url] = { source: { blob: media.blob, mimeType: chance(0.7) ? media.mimeType : pick(['image/png', '', 'application/octet-stream', 'IMAGE/JPEG; q=1']) }, ...(media.sent && { sent: media.sent }) };
      return url;
    }
    const data = readFileSync(path.join(blobs, media.blob));
    if (media.sent) assets[`sha256:${media.blob}`] = { sent: media.sent };
    const mime = chance(0.7) ? media.mimeType : pick(['image/png', 'image/jpg', 'text/plain', 'image/svg+xml']);
    return `data:${mime};base64,${data.toString('base64')}`;
  };
  const part = (role: string): any => {
    const kind = random();
    if (kind < 0.55) return { text: text(), type: 'text' };
    if (kind < 0.8) return { image_url: { url: image(), ...(chance(0.2) && { detail: 'high' }) }, type: 'image_url' };
    if (role === 'assistant')
      return pick([
        { signature: chance(0.7) ? 'sig' : undefined, thinking: text(), type: 'thinking' },
        { data: 'xx', type: 'redacted_thinking' },
      ]);
    if (kind < 0.88) return { type: 'video_url', video_url: { url: pick(['https://files.test/v.mp4', 'data:video/mp4;base64,AAAA']) } };
    return { text: text(), type: 'text' };
  };
  const content = (role: string): any =>
    chance(0.6) ? text() : Array.from({ length: int(4) }, () => part(role));

  const tools = chance(0.75) ? NAMES.filter(() => chance(0.6)).map(tool) : undefined;
  if (tools && chance(0.05)) tools.length = 0;
  const messages: any[] = [];
  const system = `You are ${text()} helpful.\n<tools>a</tools>\n${text()}`;
  if (chance(0.7)) messages.push({ content: chance(0.9) ? system : content('system'), role: 'system' });
  const ids: string[] = [];
  for (let turn = int(5); turn >= 0; turn--) {
    messages.push({ content: content('user'), role: 'user' });
    if (chance(0.1)) messages.push({ content: text(), role: 'system' });
    if (chance(0.25) && turn === 0) break;
    const calls = Array.from({ length: chance(0.5) ? 1 + int(3) : 0 }, () => {
      const id = `call_${ids.length}`;
      ids.push(id);
      return {
        function: {
          arguments: pick(['{}', '{"q":"x","2":1,"1":2}', '', '[{"a":1.50}]', '{bad', 'null', '"s"', '{"n":1e400,"m":12345678901234567890}', '{"u":"\\ud83d"}']),
          name: pick(NAMES),
        },
        id,
        type: 'function',
      };
    });
    const reasoning = pick([
      undefined, undefined, { content: 'thought' }, { content: 'thought', signature: 'sig1' },
      { content: '' , signature: 's' }, { content: 'thought', signature: 'sig2', duration: 12 },
    ]);
    messages.push({
      content: content('assistant'),
      role: 'assistant',
      ...(reasoning && { reasoning }),
      ...(chance(0.6) && { model: pick([...models, 'gpt-5.5', 'claude-3-5-sonnet-20241022']) }),
      ...(chance(0.6) && { provider: pick(['anthropic', 'bedrock', 'lobehub', 'openai', route.provider]) }),
      ...(calls.length > 0 && { tool_calls: calls }),
    });
    for (const call of calls)
      if (chance(0.92))
        messages.push({ content: chance(0.85) ? text() : content('tool'), name: call.function.name, role: 'tool', tool_call_id: call.id });
    if (chance(0.08)) messages.push({ content: content('tool'), role: 'tool', tool_call_id: 'orphan' });
    if (chance(0.1) && messages.length > 2) {
      const [last] = messages.splice(-1);
      messages.splice(messages.length - 1, 0, last);
    }
  }

  const options: any = {
    ...(chance(0.8) && { user: 'user_1' }),
    metadata: { topicId: 'tpc_1', trigger: 'chat' },
  };
  if (tools?.length && ids.length > 0 && chance(0.6)) {
    const names = tools.map((t) => t.function.name).filter(() => chance(0.4));
    const revisions = Object.fromEntries(
      names.map((name) => [name, chance(0.95) ? stableDigest(tools.find((t) => t.function.name === name)) : 'old']),
    );
    const target = pick(ids);
    const revised = chance(0.6);
    if (chance(0.6)) {
      const start = system.indexOf('<tools>');
      messages[int(messages.length)].toolActivationPlan = {
        results: [{ callId: target, content: `Activated ${names.join()}`, ...(revised && { definitionRevisions: revisions }), toolNames: names }],
        ...(chance(0.5) && { system: { original: '<tools>a</tools>', replacement: pick(['', '<tools/>']), start } }),
      };
    }
    if (chance(0.6)) {
      const systems = messages.filter((m) => m.role === 'system' && typeof m.content === 'string' && m.content.trim());
      options.toolActivationContext = {
        additions: [{ afterToolCallId: target, ...(revised && { definitionRevisions: revisions }), ...(chance(0.5) && { instructions: text() }), names }],
        ...(chance(0.4) && { system: { current: systems.map((m) => m.content).join('\n\n'), initial: pick(['initial', '']) } }),
      };
    }
  }

  const payload: any = {
    messages,
    model: pick(models),
    ...(tools && { tools }),
    ...(chance(0.25) && { tool_choice: pick(['auto', 'none', 'required', 'any', { function: { name: NAMES[0] }, type: 'function' }]) }),
    ...(chance(0.6) && { temperature: pick([0, 0.5, 1, 1.3, 2, null]) }),
    ...(chance(0.4) && { top_p: pick([0, 0.4, 1, 1.5]) }),
    ...(chance(0.2) && { frequency_penalty: pick([0, 0.5]), presence_penalty: pick([0, 1.2]) }),
    ...(chance(0.4) && { max_tokens: pick([1, 1000, 64_000, 0]) }),
    ...(chance(0.4) && { thinking: pick([{ budget_tokens: 2048, type: 'enabled' }, { budget_tokens: 0, type: 'enabled' }, { type: 'adaptive' }, { type: 'disabled' }, { display: 'omitted', type: 'adaptive' }]) }),
    ...(chance(0.3) && { effort: pick(['low', 'high', 'xhigh', 'max']) }),
    ...(chance(0.3) && { reasoning_effort: pick(['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max']) }),
    ...(chance(0.3) && { enabledContextCaching: chance(0.5) }),
    ...(chance(0.12) && { enabledSearch: true }),
    ...(chance(0.7) && { stream: chance(0.8) }),
    ...(chance(0.3) && { preserveThinking: chance(0.5) }),
  };
  if (options.toolActivationContext && chance(0.6)) {
    // Every condition of inline tool changes has to hold at once.
    delete payload.enabledSearch;
    delete payload.enabledContextCaching;
    payload.model = pick(models.slice(0, 3));
    route.options = { baseURL: 'https://api.anthropic.com' };
  }
  if (chance(0.3)) route.options.modelIdMapping = { [payload.model]: pick(models) };
  if (chance(0.3)) route.options.toolResultAnchoring = pick(['on', 'off', 'TRUE', 'x']);
  if (chance(0.3)) route.options.defaultHeaders = pick<any>([{ 'X-A': '1' }, { 'Anthropic-Beta': 'inline-tools-2026-09-15, b' }, { 'User-Agent': 'custom', 'x-b': '2' }]);
  return {
    v: 1, name: `${api}-${index}`, op: 'op_synthetic', seq: index, step: 0, call: 1, kind: 'turn',
    payload, options, route, assets,
    env: Object.fromEntries(ENV.map((name) => [name, chance(name === 'ANTHROPIC_ENABLE_INLINE_TOOLS' ? 0.6 : 0.3) ? pick(ENV_VALUES[name] ?? ['1', '0']) : null])),
  };
};

const ENV_VALUES: Record<string, string[]> = {
  ANTHROPIC_BETA_HEADERS: ['beta-1', 'beta-1, inline-tools-2026-09-15'],
  ANTHROPIC_ENABLE_INLINE_TOOLS: ['1', '1', '0'],
  ANTHROPIC_MAX_USES: ['3', 'x', ' 5 ', '-1', '2.5', ''],
};
let ENV: string[] = [];

const CLAUDE = [
  'claude-sonnet-5-6', 'claude-opus-5-6', 'claude-opus-4-8', 'claude-opus-4-7', 'claude-sonnet-4-6', 'claude-opus-4-5-20251101',
  'claude-haiku-4-5-20251001', 'claude-haiku-5-5', 'claude-fable-5-2', 'claude-mythos-5-1', 'claude-3-5-sonnet-20241022', 'claude-3-7-sonnet-20250219',
  'claude-3-opus-20240229', 'anthropic/claude-opus-4.8', 'us.anthropic.claude-sonnet-5-5-v1:0', 'claude-sonnet-5', 'logical-model', 'claude-opus-5',
];
const SETS: Record<string, { env: string[]; models: string[]; routes: any[] }> = {
  anthropic: {
    env: ['ANTHROPIC_BETA_HEADERS', 'ANTHROPIC_ENABLE_INLINE_TOOLS', 'ANTHROPIC_MAX_USES'],
    models: CLAUDE,
    routes: ['https://api.anthropic.com', 'https://api.anthropic.com/', 'https://relay.test/v1', 'https://relay.test/x/v1/messages/', ' https://relay.test/y ', undefined].map((baseURL) => ({
      apiType: 'anthropic', provider: 'lobehub', options: { ...(baseURL && { baseURL }) },
    })),
  },
};
const set = SETS[api];
if (!set) throw new Error(`unknown api type ${api}`);
ENV = set.env;
for (let i = 0; i < Number(count); i++) process.stdout.write(JSON.stringify(makeCall(i, set.models, set.routes)) + '\n');
