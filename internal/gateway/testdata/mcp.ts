import { once } from 'node:events';
import { createInterface } from 'node:readline';

const src = process.cwd();
const { GatewayClient } = await import(src + '/packages/device-gateway-client/src/client.ts');
const { bindGatewayClientHandlers } = await import(src + '/apps/cli/src/commands/connect/handlers.ts');
const { disposeDeviceMcp } = await import(src + '/apps/cli/src/device/mcp.ts');

const gatewayUrl = process.env.TEST_GATEWAY!;
const serverUrl = process.env.TEST_HOST!;
const auth = () => ({ serverUrl, token: 'fixture', tokenType: 'apiKey', userId: 'owner' });
const client = new GatewayClient({
  autoReconnect: false,
  channel: 'cli',
  deviceId: 'test',
  gatewayUrl,
  issueLoopTicket: async () => ({
    expiresAtMs: Date.now() + 60_000,
    gatewayUrl,
    token: process.env.TEST_TICKET,
  }),
  serverUrl,
  token: '',
  tunnel: false,
  userId: 'owner',
  workspaceId: 'team',
});
let requests = 0;
let finished = 0;
let errors = 0;
bindGatewayClientHandlers(
  client,
  {
    activity: { begin: () => () => finished++ },
    delegated: true,
    error: () => errors++,
    getAuth: auth,
    getToolAuth: auth,
    info: () => {},
    maintenance: { run: (task: () => Promise<void>) => task() },
    recordRequest: () => requests++,
  },
  'team',
);

async function connect() {
  const ready = once(client, 'connected');
  await client.connect();
  await ready;
  console.log('online');
}

await connect();
for await (const instruction of createInterface({ input: process.stdin })) {
  if (instruction === 'reconnect') {
    await client.disconnect();
    await connect();
  } else if (instruction === 'verify') {
    const deadline = Date.now() + 2000;
    while (finished < requests && Date.now() < deadline) await Bun.sleep(10);
    console.log(JSON.stringify({ requests, finished, errors }));
    break;
  } else throw new Error('Unknown test instruction');
}
await client.disconnect();
await disposeDeviceMcp();
