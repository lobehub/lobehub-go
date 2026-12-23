/**
 * Copies the tables of a LobeHub checkout that internal/rules embeds.
 *
 *   tsx scripts/rules/export.cts <lobehub checkout> <output directory>
 */
const { writeFileSync } = require('node:fs');
const path = require('node:path');
const { load, loadInternals } = require('./kit.cts');

const directory = process.argv[3];
const write = (name: string, value: unknown) => writeFileSync(path.join(directory, name), JSON.stringify(value, null, 2) + '\n');

write('blacklist.json', load('packages/agent-runtime/src/audit/defaultSecurityBlacklist.ts').DEFAULT_SECURITY_BLACKLIST);
const { CODE_ALIASES, ERROR_CODE_SPECS } = loadInternals('packages/model-runtime/src/errors/specs.ts', ['CODE_ALIASES', 'ERROR_CODE_SPECS']);
write('error_codes.json', {
  aliases: CODE_ALIASES,
  retryable: Object.fromEntries(Object.values(ERROR_CODE_SPECS).map((spec: any) => [spec.code, spec.retryable])),
});
const prompts = loadInternals('packages/prompts/src/prompts/compressContext/index.ts', ['SNAPSHOT_OPENING', 'TRANSCRIPT_TAGS_RULE', 'firstCompressionInstruction', 'keptRecentHistoryInstruction', 'updateInstruction']);
write('compression.json', {
  first: prompts.firstCompressionInstruction,
  kept: prompts.keptRecentHistoryInstruction,
  opening: prompts.SNAPSHOT_OPENING,
  system: load('packages/prompts/src/prompts/compressContext/index.ts').compressContextSystemPrompt,
  tags: prompts.TRANSCRIPT_TAGS_RULE,
  update: prompts.updateInstruction,
});
process.exit(0);
