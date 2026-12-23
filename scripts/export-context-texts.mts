/**
 * Prints the fixed texts and lists internal/contextengine takes from LobeHub.
 *
 *   tsx scripts/export-context-texts.mts <lobehub checkout> > internal/contextengine/texts.json
 */
import { legacy } from './legacy-modules.mts';

const load = legacy(process.argv[2]);

const { groupContextTemplate, inlineVisualsPrompt } = load('packages/prompts/src/index.ts');
const { formatSandboxStoragePromptVariables } = load(
  'packages/builtin-tool-cloud-sandbox/src/index.ts',
);
const { getShellSyntaxGuidance } = load('packages/builtin-tool-local-system/src/index.ts');
const { PageAgentIdentifier } = load('packages/builtin-tool-page-agent/src/index.ts');
const { ModelProvider } = load('packages/model-bank/src/const/modelProvider.ts');
const { BOT_NO_REPLY_REASONS } = load('packages/types/src/index.ts');

const texts = {
  groupContext: groupContextTemplate,
  inlineVisuals: inlineVisualsPrompt,
  noReplyReasons: BOT_NO_REPLY_REASONS,
  pageAgent: PageAgentIdentifier,
  providers: Object.values(ModelProvider),
  shellSyntax: getShellSyntaxGuidance(undefined),
  ...formatSandboxStoragePromptVariables(),
};
process.stdout.write(`${JSON.stringify(texts, null, 2)}\n`);
