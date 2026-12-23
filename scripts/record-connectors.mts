// Records what LobeHub says a user set for an API of a builtin tool, for random
// connectors, agents and topics.
// Usage: tsx --tsconfig <lobehub>/tsconfig.json record-connectors.mts <lobehub checkout> <schema.sql> <database url> <seed> <count>
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';

import { legacy } from './legacy-modules.mts';

const [root, schema, url, seed, count] = process.argv.slice(2);
Object.assign(process.env, { DATABASE_URL: url, KEY_VAULTS_SECRET: 'x'.repeat(32), NODE_ENV: 'test' });
const load = createRequire(path.join(root, 'packages/database/package.json'));
const { Client } = load('pg');
const { drizzle } = load('drizzle-orm/node-postgres');
const from = legacy(root);
const { getConnectorToolPermission } = from('src/libs/mcp/connectorPermissionCheck.ts');

let state = Number(seed);
const random = () => {
  state = (state + 0x6d2b79f5) | 0;
  let t = Math.imul(state ^ (state >>> 15), 1 | state);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const chance = (p: number) => random() < p;
const pick = <T,>(items: T[]): T => items[Math.floor(random() * items.length)];
const uuid = () => Math.floor(random() * 2 ** 32).toString(16).padStart(8, '0') + '-0000-4000-8000-' + Math.floor(random() * 2 ** 48).toString(16).padStart(12, '0');

const make = (n: number) => {
  const id = (name: string) => `${name}${n}`;
  const workspace = chance(0.7) ? id('w') : null;
  const owner = () => (chance(0.85) ? 'me' : 'peer');
  const identifier = 'lobe-local-system';
  const connectors = Array.from({ length: pick([0, 1, 1, 2, 3, 4]) }, () => {
    const home = chance(0.75) ? workspace : null;
    return {
      agent_id: chance(0.15) ? id(pick(['a', 'a', 'b'])) : null, id: uuid(), identifier: chance(0.93) ? identifier : 'lobe-browser',
      mcp_connection_type: pick([null, null, null, 'stdio', 'cloud', 'http']), mcp_server_url: chance(0.15) ? 'https://mcp.test' : null,
      metadata: pick([null, null, {}, { mountedByAgentId: id('a') }, { mountedByAgentId: id('b') }, { agentEval: { datasetId: 'd' } }]),
      name: 'c', source_type: 'builtin', status: 'connected', user_id: owner(), visibility: chance(0.4) ? 'private' : 'public', workspace_id: home,
    };
  });
  const tables: Record<string, any[]> = {
    workspaces: [{ id: id('w'), name: 'w', primary_owner_id: 'me', slug: id('w') }],
    agents: ['a', 'b'].map((name) => ({ id: id(name), user_id: owner(), visibility: chance(0.7) ? 'private' : 'public', workspace_id: workspace })),
    topics: [{
      agent_id: chance(0.93) ? id('a') : id('b'), id: id('t'), sender_id: chance(0.05) ? 'peer' : null,
      trigger: pick([null, null, null, null, 'chat', 'channel', 'agent_share', 'bot']), user_id: owner(), workspace_id: workspace,
    }],
    topic_shares: chance(0.3) ? [{ id: id('s'), topic_id: id('t'), user_id: 'me', visibility: pick(['private', 'link']) }] : [],
    user_connectors: connectors,
    user_connector_tools: connectors.flatMap((c) => ['runCommand', 'readFile'].filter(() => chance(0.8)).map((tool_name) => ({
      crud_type: 'read', id: uuid(), metadata: pick([null, null, null, { unavailable: true }, { unavailable: false }]), permission: pick(['disabled', 'disabled', 'needs_approval', 'auto']),
      tool_name, user_connector_id: c.id, user_id: chance(0.93) ? c.user_id : 'peer', workspace_id: chance(0.93) ? c.workspace_id : workspace,
    }))),
  };
  return { identifier, scope: { agentId: id('a'), topicId: id('t'), userId: 'me', ...(workspace && { workspaceId: workspace }) }, tables };
};

const main = async () => {
  const client = new Client({ connectionString: url });
  await client.connect();
  const name = 'connectors_' + process.pid;
  await client.query(`CREATE SCHEMA ${name}`);
  try {
    await client.query(`SET search_path TO ${name}`);
    await client.query(readFileSync(schema, 'utf8').replaceAll('"public".', ''));
    await client.query(`INSERT INTO users (id) VALUES ('me'), ('peer')`);
    const db = drizzle(client, { schema: from('packages/database/src/schemas/index.ts') });
    for (let n = 0; n < Number(count); n++) {
      const { identifier, scope, tables } = make(n);
      // The personal ones count for every case.
      await client.query('DELETE FROM user_connectors');
      for (const [table, rows] of Object.entries(tables)) {
        if (!rows.length) continue;
        const columns = Object.keys(rows[0]).map((c) => `"${c}"`).join(', ');
        await client.query(`INSERT INTO ${table} (${columns}) SELECT ${columns} FROM jsonb_populate_recordset(NULL::${table}, $1)`, [JSON.stringify(rows)]);
      }
      const permission = await getConnectorToolPermission(db, 'me', identifier, 'runCommand', scope.workspaceId, scope);
      console.log(JSON.stringify({ identifier, permission, scope, tables }));
    }
  } finally {
    await client.query(`DROP SCHEMA ${name} CASCADE`);
    await client.end();
  }
  process.exit(0);
};
main().catch((error) => {
  console.error(error);
  process.exit(1);
});
