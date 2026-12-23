/**
 * Copies the tables of a LobeHub checkout that internal/rules embeds.
 *
 *   tsx scripts/rules/export.cts <lobehub checkout> <output directory>
 */
const { writeFileSync } = require('node:fs');
const path = require('node:path');
const { load } = require('./kit.cts');

const directory = process.argv[3];
const write = (name: string, value: unknown) => writeFileSync(path.join(directory, name), JSON.stringify(value, null, 2) + '\n');

write('blacklist.json', load('packages/agent-runtime/src/audit/defaultSecurityBlacklist.ts').DEFAULT_SECURITY_BLACKLIST);
process.exit(0);
