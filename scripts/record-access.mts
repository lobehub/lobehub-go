// Records whether LobeHub lets a turn go on, for random agents, members, shares
// and devices.
// Usage: tsx --tsconfig <lobehub>/tsconfig.json record-access.mts <lobehub checkout> <schema.sql> <database url> <seed> <count>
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
const { assertStillAuthorized } = from('apps/server/src/services/agentLoop/transaction.ts');
const { DeviceModel } = from('packages/database/src/models/device.ts');

let state = Number(seed);
const random = () => {
  state = (state + 0x6d2b79f5) | 0;
  let t = Math.imul(state ^ (state >>> 15), 1 | state);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const chance = (p: number) => random() < p;
const pick = <T,>(items: T[]): T => items[Math.floor(random() * items.length)];
const users = ['me', 'peer', 'visitor'];
const levels = ['view', 'use', 'edit'];
const uuid = () => '00000000-0000-4000-8000-' + Math.floor(random() * 2 ** 48).toString(16).padStart(12, '0');

const make = (n: number) => {
  const id = (name: string) => `${name}${n}`;
  const team = chance(0.75);
  const child = chance(0.3);
  const visited = !child && chance(0.2);
  const workspace = team ? id('w') : null;
  const home = () => (chance(0.95) ? workspace : team ? null : id('w'));
  const deleted = () => (chance(0.05) ? true : null);
  const owner = () => (team ? pick(['me', 'peer', 'peer']) : chance(0.95) ? 'me' : 'peer');
  const agent = (name: string) => ({
    id: id(name), is_deleted: deleted(), slug: chance(0.3) ? pick(['inbox', 'other']) : null,
    user_id: owner(), virtual: chance(0.4), visibility: chance(0.15) ? 'private' : 'public', workspace_id: home(),
  });
  const agents = [agent('a'), agent('b')];
  // A slug is used once by a user or in a workspace.
  for (const one of agents) if (!one.workspace_id) one.slug = null;
  if (agents[0].slug === agents[1].slug) agents[1].slug = null;
  const groups = ['g', 'h'].map((name) => ({
    id: id(name), is_deleted: deleted(), user_id: owner(), visibility: chance(0.15) ? 'private' : 'public', workspace_id: home(),
  }));
  const thread = child || chance(0.3) ? id('th') : null;
  const share = visited ? uuid() : null;
  const permission = (type: string, resource: string) => [
    ...(chance(0.6) ? [{ access_level: pick(levels), resource_id: resource, resource_type: type, user_id: null, workspace_id: id('w') }] : []),
    ...(chance(0.5) ? [{ access_level: pick(levels), resource_id: resource, resource_type: type, user_id: pick(['me', 'peer']), workspace_id: id('w') }] : []),
  ];
  const device = id('d');
  const role = id('r');
  const tables: Record<string, any[]> = {
    workspaces: [{ id: id('w'), name: 'w', primary_owner_id: pick(['me', 'peer']), slug: id('w') }],
    workspace_members: chance(0.95)
      ? [{ deleted_at: chance(0.06) ? '2026-01-01T00:00:00Z' : null, role: pick(['owner', 'admin', 'member', 'member', 'member', 'viewer', 'viewer']), user_id: 'me', workspace_id: id('w') }]
      : [],
    agents,
    chat_groups: groups,
    chat_groups_agents: agents.flatMap((a) => groups.filter(() => chance(0.2)).map((g) => ({ agent_id: a.id, chat_group_id: g.id, user_id: 'me', workspace_id: workspace }))),
    topics: [{
      agent_id: child ? id(pick(['a', 'b'])) : chance(0.97) ? id('a') : id('b'), id: id('t'), is_deleted: deleted(),
      sender_id: visited ? (chance(0.93) ? 'visitor' : 'peer') : null, user_id: team ? pick(['me', 'peer']) : chance(0.97) ? 'me' : 'peer', workspace_id: home(),
    }],
    threads: thread && chance(0.96)
      ? [{ agent_id: id('a'), id: thread, is_deleted: deleted(), topic_id: id('t'), type: child ? 'isolation' : 'standalone', user_id: child || chance(0.95) ? 'me' : 'peer', workspace_id: home() }]
      : [],
    agent_shares: visited && chance(0.95) ? [{ agent_id: chance(0.95) ? id('a') : id('b'), id: share, visibility: chance(0.9) ? 'link' : 'private' }] : [],
    resource_permissions: [...agents.flatMap((a) => permission('agent', a.id)), ...groups.flatMap((g) => permission('agentGroup', g.id))],
    rbac_roles: [{ display_name: 'r', id: role, is_active: chance(0.7), name: role }],
    rbac_role_permissions: ['ai_model:invoke:all', 'ai_model:invoke:owner', 'agent:update:all', 'agent:update:owner', 'agent:read:all']
      .filter(() => chance(0.4)).map((permission_id) => ({ permission_id, role_id: role })),
    rbac_user_roles: chance(0.8)
      ? [{ expires_at: pick([null, null, null, '2020-01-01T00:00:00Z', '2099-01-01T00:00:00Z']), role_id: role, user_id: 'me', workspace_id: chance(0.7) ? null : id('w') }]
      : [],
    devices: [
      ...(chance(0.3) ? [{ user_id: pick(['me', 'peer']), visibility: 'private', workspace_id: null }] : []),
      ...(chance(0.7) ? [{ user_id: pick(['me', 'peer']), visibility: pick(['private', 'public']), workspace_id: id('w') }] : []),
    ].map((one) => ({ ...one, device_id: device, identity_source: 'machine-id' })),
  };
  return {
    device,
    scope: {
      agentId: id('a'), topicId: id('t'), userId: 'me',
      ...(workspace && { workspaceId: workspace }), ...(thread && { threadId: thread }),
      ...(chance(0.3) && { groupId: id(pick(['g', 'h'])) }), ...(child && { parentTurnId: 'op_go_parent' }),
      ...(visited && { visitor: { canUseDevice: true, shareId: share, userId: 'visitor' } }),
    },
    tables,
  };
};

const main = async () => {
  const client = new Client({ connectionString: url });
  await client.connect();
  const name = 'access_' + process.pid;
  await client.query(`CREATE SCHEMA ${name}`);
  try {
    await client.query(`SET search_path TO ${name}`);
    await client.query(readFileSync(schema, 'utf8').replaceAll('"public".', ''));
    await client.query(`INSERT INTO users (id) SELECT unnest($1::text[])`, [users]);
    await client.query(`INSERT INTO rbac_permissions (id, code, name, category, is_active)
      SELECT c, c, c, 'c', c <> 'ai_model:invoke:owner' FROM unnest(ARRAY['ai_model:invoke:all','ai_model:invoke:owner','agent:update:all','agent:update:owner','agent:read:all']) c`);
    const db = drizzle(client, { schema: from('packages/database/src/schemas/index.ts') });
    for (let n = 0; n < Number(count); n++) {
      const { device, scope, tables } = make(n);
      // These count for every workspace of the user.
      await client.query('DELETE FROM rbac_user_roles');
      for (const [table, rows] of Object.entries(tables)) {
        if (!rows.length) continue;
        const columns = Object.keys(rows[0]).map((c) => `"${c}"`).join(', ');
        await client.query(`INSERT INTO ${table} (${columns}) SELECT ${columns} FROM jsonb_populate_recordset(NULL::${table}, $1)`, [JSON.stringify(rows)]);
      }
      const row = {
        agentId: scope.agentId, appContext: {}, chatGroupId: scope.groupId ?? null, id: 'op', threadId: scope.threadId ?? null,
        topicId: scope.topicId, userId: 'me', workspaceId: scope.workspaceId ?? null,
      };
      const turnState = {
        ...(scope.parentTurnId && { child: {} }),
        ...(scope.visitor && { agentShare: { agentId: scope.agentId, shareId: scope.visitor.shareId, visitorUserId: 'visitor' } }),
      };
      const allowed = await assertStillAuthorized({ db, row, state: turnState }).then(() => true, (error: any) => {
        if (!/revoked|authoriz|permission|forbidden/i.test(`${error?.code} ${error?.message} ${error?.reason}`)) throw error;
        return false;
      });
      const devices = new DeviceModel(db, 'me', scope.workspaceId);
      const enrolled = (await devices.findPersonalByDeviceId(device)) ?? (scope.workspaceId && (await devices.findWorkspaceDeviceById(device)));
      console.log(JSON.stringify({ allowed, device, enrolled: enrolled ? [enrolled.userId, enrolled.workspaceId ?? ''] : null, scope, tables }));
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
