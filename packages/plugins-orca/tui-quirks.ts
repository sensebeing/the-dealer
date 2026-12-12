import { singleLine } from '../subprocess/index.ts';
export { trustAntigravityWorkspace, defaultAgentLaunchCommand } from '../plugins-agent-host/hosts.ts';

function findOrcaComposerPrompt(
  lines: string[],
  agentIdentity?: unknown,
): { index: number; firstLine: string; glyph: '>' | '›' } | undefined {
  if (agentIdentity === 'codex') {
    for (let i = lines.length - 1; i >= 0; i--) {
      // Codex renders the composer glyph at column 0; multiline draft continuations are indented.
      const match = /^›\s*(.*)$/.exec(lines[i]);
      if (match) return { index: i, firstLine: match[1].trim(), glyph: '›' };
    }
  }
  for (let i = lines.length - 1; i >= 0; i--) {
    const match = /^\s*>\s*(.*)$/.exec(lines[i]);
    if (match) return { index: i, firstLine: match[1].trim(), glyph: '>' };
  }
  return undefined;
}

export function hasOrcaComposerPrompt(preview: string, agentIdentity?: unknown): boolean {
  return findOrcaComposerPrompt(preview.split(/\r?\n/), agentIdentity) !== undefined;
}

const CODEX_STATUS_BAR_PATTERN = /\bContext\s+\d+%|\b\d+%\s+(?:used|left)\b|\bcontext\s+left\b/i;
const CODEX_SHORTCUT_BAR_PATTERN =
  /^(?:(?:\? for shortcuts|← for agents|shift\+tab to cycle|tab to queue(?: message)?|esc to interrupt)|ctrl\+[a-z?]\s+(?:to\s+\w+|for\s+\w+|newline|quit|exit))(?:$|\s+·\s+|\s{2,})/i;

function isCodexStatusBarLine(line: string): boolean {
  const trimmed = line.trim();
  return trimmed.includes('·') && CODEX_STATUS_BAR_PATTERN.test(trimmed);
}

function isCodexShortcutBarLine(line: string): boolean {
  const trimmed = line.trim();
  return trimmed.length > 0 && CODEX_SHORTCUT_BAR_PATTERN.test(trimmed);
}

/** Recognize Codex's borderless model/context and shortcut footer lines below `› `. */
export function isCodexFooterLine(line: string): boolean {
  return isCodexStatusBarLine(line) || isCodexShortcutBarLine(line);
}

/**
 * Strip only the validated trailing Codex footer region (at most one shortcut bar at the
 * bottom and at most one model/context status bar immediately above it) so footer-like
 * continuation lines inside an actual multiline draft are never skipped.
 */
function stripTrailingCodexFooter(afterPrompt: readonly string[]): readonly string[] {
  let end = afterPrompt.length;
  while (end > 0 && afterPrompt[end - 1].trim() === '') end--;
  if (end > 0 && isCodexShortcutBarLine(afterPrompt[end - 1])) end--;
  if (end > 0 && isCodexStatusBarLine(afterPrompt[end - 1])) end--;
  return afterPrompt.slice(0, end);
}

/** A human draft or unconfirmed Pilot recommendation owns the composer until submitted. */
export function isOrcaComposerEmpty(preview: string, agentIdentity?: unknown): boolean {
  const lines = preview.split(/\r?\n/);
  const prompt = findOrcaComposerPrompt(lines, agentIdentity);
  if (!prompt) return true;
  const afterPrompt = lines.slice(prompt.index + 1);
  let composerContinuation: readonly string[];
  if (agentIdentity === 'codex' && prompt.glyph === '›') {
    composerContinuation = stripTrailingCodexFooter(afterPrompt);
  } else {
    const separatorIndex = afterPrompt.findIndex(line => /^\s*[─━═\-]{5,}\s*$/.test(line));
    composerContinuation = separatorIndex !== -1 ? afterPrompt.slice(0, separatorIndex) : afterPrompt;
  }
  if (composerContinuation.some(line => line.trim())) return false;
  const promptLine = `${prompt.glyph} ${prompt.firstLine}`;
  return (
    prompt.firstLine === '' ||
    isAntigravityModePlaceholder(promptLine, agentIdentity) ||
    isCodexComposerPlaceholder(promptLine, agentIdentity)
  );
}

/**
 * Antigravity (agy >= 1.5.9) draws these exact execution-mode hints inside an empty `> `
 * composer. Orca's plain-text preview strips the dim styling, and Antigravity may truncate the
 * hint with an ellipsis in narrow background tabs (around 58 columns). Only this vocabulary
 * identifies placeholders. A changed hint or an unknown agent keeps the composer busy.
 */
const ANTIGRAVITY_MODE_PLACEHOLDERS: ReadonlySet<string> = new Set([
  '> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)',
  '> Plan mode: research & plan only (shift+tab to cycle)',
  '> Accept-edits mode: file edits auto-approved (shift+tab to cycle)',
  '> Best-of-N mode: fork into parallel arms and pick a winner (shift+tab to cycle)',
]);

/** Recognize complete or ellipsis-truncated official hints on an Antigravity composer. */
export function isAntigravityModePlaceholder(previewLine: string, agentIdentity?: unknown): boolean {
  if (agentIdentity !== 'antigravity') return false;
  const normalized = singleLine(previewLine);
  if (ANTIGRAVITY_MODE_PLACEHOLDERS.has(normalized)) return true;

  const prefix = normalized.replace(/(?:\.\.\.|…)$/, '');
  if (prefix === normalized) return false;
  const modeSeparator = ' mode: ';
  const modeIndex = prefix.indexOf(modeSeparator);
  if (modeIndex === -1 || prefix.trimEnd().length <= modeIndex + modeSeparator.length) return false;

  for (const placeholder of ANTIGRAVITY_MODE_PLACEHOLDERS) {
    if (prefix.length < placeholder.length && placeholder.startsWith(prefix)) return true;
  }
  return false;
}

/**
 * Codex CLI (codex-cli >= 0.177.3) renders this sole non-task UI meta-placeholder inside an empty
 * `› ` (U+203A) composer, optionally truncating it with an ellipsis in narrow background tabs.
 * Because Orca's plain-text screen surface strips ANSI dim styling, only this non-task
 * meta-placeholder is exempted; task-like phrases (such as `Summarize recent commits` or
 * `Explain this codebase`) are intentionally excluded and fail closed as unsent drafts.
 */
const CODEX_COMPOSER_PLACEHOLDERS: ReadonlySet<string> = new Set([
  '› Ask Codex to do anything',
]);

const CODEX_PLACEHOLDER_PREFIX_ANCHOR = '› Ask Codex to ';

/**
 * Recognize the complete or ellipsis-truncated Codex empty-composer meta-placeholder.
 * Symmetric with `isAntigravityModePlaceholder(previewLine, agentIdentity)`: requires the
 * leading `› ` prompt and `agentIdentity === 'codex'`, and accepts ellipsis truncation only
 * when the prefix extends past `› Ask Codex to `.
 */
export function isCodexComposerPlaceholder(previewLine: string, agentIdentity?: unknown): boolean {
  if (agentIdentity !== 'codex') return false;
  const normalized = singleLine(previewLine);
  if (CODEX_COMPOSER_PLACEHOLDERS.has(normalized)) return true;

  const prefix = normalized.replace(/(?:\.\.\.|…)$/, '');
  if (
    prefix === normalized ||
    !prefix.startsWith(CODEX_PLACEHOLDER_PREFIX_ANCHOR) ||
    prefix.trimEnd().length <= CODEX_PLACEHOLDER_PREFIX_ANCHOR.length
  ) {
    return false;
  }

  for (const placeholder of CODEX_COMPOSER_PLACEHOLDERS) {
    if (prefix.length < placeholder.length && placeholder.startsWith(prefix)) return true;
  }
  return false;
}
