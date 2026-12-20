import assert from 'node:assert/strict';
import { readFile, realpath, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const source = process.cwd();
const { GatewayClient } = await import(source + '/packages/device-gateway-client/src/client.ts');
const { deviceProof } = await import(source + '/apps/server/src/modules/AgentLoop/deviceProof.ts');
const { getFileVersion, withDeviceDirectory } = await import(
  source + '/packages/local-file-shell/src/deviceDirectory.ts'
);
const { checkFileMutation } = await import(
  source + '/packages/local-file-shell/src/deviceFileVersion.ts'
);
const dir = await realpath(process.env.SCRATCH!);
const directory = { root: dir, path: dir };
const actor = { userId: 'owner' };
const device = { deviceId: 'test' };
const gatewayUrl = process.env.TEST_GATEWAY!;
const config = { LOOP_GATEWAY_JWT_SECRET: process.env.TEST_KEY };
const client = new GatewayClient({
  ...device,
  ...actor,
  channel: 'cli',
  autoReconnect: false,
  tunnel: false,
  loopDirectoryV1: true,
  loopFileVersionV1: true,
  issueLoopTicket: async () => ({
    expiresAtMs: Date.now() + 60000,
    gatewayUrl,
    token: process.env.TEST_TICKET,
  }),
  token: '',
});
let calls = 0;
let writes = 0;
let probes = 0;
let target = '';
let destination = '';
const inputLines = createInterface({ input: process.stdin });
const lines = inputLines[Symbol.asyncIterator]();
const online = new Promise<void>((resolve, reject) => {
  client.on('connected', resolve);
  client.on('auth_failed', () => reject(new Error('authentication failed')));
});
client.on('rpc_request', async ({ method, params, requestId }) => {
  assert.equal(method, 'getFileVersion');
  assert.equal(JSON.stringify(params).includes('private-input'), false);
  probes++;
  const data = await getFileVersion(params);
  client.sendRpcResponse({ requestId, result: { success: true, data } });
});
client.on('tool_call_request', async ({ toolCall, requestId }) => {
  calls++;
  const api = toolCall.apiName;
  const input = JSON.parse(toolCall.arguments);
  let success = false;
  try {
    await withDeviceDirectory(api, input, async (args) => {
      const path = api === 'moveFiles' ? args.items[0].oldPath : (args.path ?? args.file_path);
      assert.equal(path, target);
      await checkFileMutation(path);
      if (api === 'moveFiles') await checkFileMutation(destination);
      writes++;
      if (api === 'moveFiles') await rename(path, destination);
      else await writeFile(path, 'mutated');
    });
    success = true;
  } catch {
    // Keep fixture paths and file contents out of the dispatch result.
  }
  client.sendToolCallResponse({ requestId, result: { success, content: '' } });
});
await client.connect();
await online;
for (const api of ['writeFile', 'editFile', 'moveFiles']) {
  for (const replaced of [true, false]) {
    const index = calls;
    target = join(dir, 'source-' + index);
    destination = join(dir, 'destination-' + index);
    const file = api === 'moveFiles' ? destination : target;
    await writeFile(target, 'original');
    if (api === 'moveFiles') await writeFile(destination, 'original');
    const args =
      api === 'moveFiles'
        ? { items: [{ oldPath: target, newPath: destination }] }
        : api === 'writeFile'
          ? { path: target }
          : { file_path: target };
    const body = JSON.stringify({ api, args, __loopDirectory: directory });
    const token = await deviceProof(config, 'file-version', actor, device, body);
    const response = await fetch(gatewayUrl + '/loop/v1/file-version', {
      body,
      headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json' },
      method: 'POST',
      redirect: 'error',
    });
    assert.equal(response.status, 200);
    const result = await response.json();
    assert.deepEqual(Object.keys(result), ['resourceVersion']);
    assert.match(result.resourceVersion, /^[0-9a-f]{64}$/);
    if (replaced) {
      // An unrelated writer atomically swaps in another regular file with
      // identical bytes. A content hash alone would miss this change.
      await writeFile(file + '.new', 'original');
      await rename(file + '.new', file);
    }
    const before = writes;
    const input: Record<string, unknown> = {
      ...args,
      __loopDirectory: { ...directory, ...result },
    };
    if (api === 'writeFile') input.content = 'private-input';
    if (api === 'editFile') input.new_string = 'private-input';
    console.log(JSON.stringify({ api, input, replaced }));
    const ack = await lines.next();
    assert.equal(ack.value, 'done');
    assert.equal(calls, index + 1);
    assert.equal(writes - before, replaced ? 0 : 1);
    assert.equal(
      await readFile(file, 'utf8'),
      replaced || api === 'moveFiles' ? 'original' : 'mutated',
    );
  }
}
assert.deepEqual([probes, calls, writes], [6, 6, 3]);
await client.disconnect();
inputLines.close();
await Bun.write(Bun.stdout, 'verified\n');
process.exit(0);
