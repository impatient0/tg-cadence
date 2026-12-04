#!/usr/bin/env node
// PreToolUse secret-exposure bump-stop (`read_file`/`view_file`/`view_file_outline`/
// `view_code_item`/`grep_search`/`run_command` in Antigravity, `Read`/`Grep`/`Bash` in
// Claude Code; governed by docs/adr/0007-thin-ergonomic-bump-stops-over-userland-dlp.md).

import { realpathSync } from 'node:fs';
import { homedir } from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { readHookInput, emitDecision, existingAncestor, isDirectoryInRiggedRepo } from './lib/hook-io.mjs';
import { loadDenyPolicy, evaluatePath, isSearchGlobDenied } from './lib/deny-policy.mjs';
import {
  stripHeredocs, tokenize, stripWrappers, parseCdSegment,
  parseNestedCommand, extractSubshells, splitCommandLists, hasStdoutRedirect,
} from './lib/shell-parser.mjs';

const SEARCH_TOOLS = new Set(['grep_search', 'Grep']);
const FILE_PRINT_BINS = new Set(['cat', 'head', 'tail', 'less', 'more', 'bat']);
const SOPS_VALUE_FLAGS = new Set([
  '--output', '--output-type', '--input-type', '--config', '--kms', '--pgp',
  '--age', '--gcp-kms', '--azure-kv', '--hc-vault-transit', '--user', '--filename',
]);
const FILE_PRINT_VALUE_FLAGS = {
  head: new Set(['-n', '-c', '--lines', '--bytes']),
  tail: new Set(['-n', '-c', '--lines', '--bytes']),
  bat: new Set(['--theme', '--language', '--style', '--line-range']),
};

function resolvePathInput(targetPath, cwd, homeDir) {
  if (typeof targetPath !== 'string' || !targetPath.trim()) return null;
  const trimmed = targetPath.trim();
  if (trimmed === '~') return path.resolve(homeDir);
  if (trimmed.startsWith('~/')) return path.resolve(homeDir, trimmed.slice(2));
  return path.isAbsolute(trimmed) ? path.resolve(trimmed) : path.resolve(cwd, trimmed);
}

function isTargetInRiggedRepo(targetPath, cwd, homeDir) {
  const abs = resolvePathInput(targetPath, cwd, homeDir);
  return abs ? isDirectoryInRiggedRepo(abs, cwd) : false;
}

function checkPathReadTarget(policy, targetPath, { cwd }) {
  const evalRes = evaluatePath(policy, targetPath, { cwd });
  if (!evalRes.denied) return null;
  return {
    decision: 'deny',
    reason:
      `Refusing to read secret-protected path \`${targetPath}\` (matched rule \`${evalRes.matchedRule}\`). ` +
      'See `skills/secure-credential-handoff/SKILL.md` for zero-stdout `grep -q \'^VAR=\'` checks, `sops exec-env` / `sops exec-file`, or user-managed `.env.local` handoff.',
  };
}

function evaluateSearchTool(policy, searchPath, searchGlobs, { cwd }) {
  for (const glob of searchGlobs ?? []) {
    if (isSearchGlobDenied(policy, glob)) {
      return {
        decision: 'deny',
        reason: `Refusing search glob \`${glob}\`: filter targets secret-protected files. See \`skills/secure-credential-handoff/SKILL.md\`.`,
      };
    }
  }
  const effectiveSearchPath = searchPath || cwd;
  if (effectiveSearchPath) {
    const evalRes = evaluatePath(policy, effectiveSearchPath, { cwd });
    if (evalRes.denied) {
      return {
        decision: 'deny',
        reason: `Refusing to search secret-protected path \`${effectiveSearchPath}\` (matched rule \`${evalRes.matchedRule}\`). See \`skills/secure-credential-handoff/SKILL.md\`.`,
      };
    }
  }
  return { decision: 'allow', reason: null };
}

function checkShellFileRead(bin, rest, policy, cwd) {
  if (!bin || !FILE_PRINT_BINS.has(bin)) return null;
  const valueFlags = FILE_PRINT_VALUE_FLAGS[bin];
  let afterDoubleDash = false;
  for (let i = 0; i < rest.length; i++) {
    const tok = rest[i];
    if (!afterDoubleDash && tok === '--') { afterDoubleDash = true; continue; }
    if (!afterDoubleDash && tok.startsWith('-') && tok !== '-') {
      if (valueFlags && !tok.includes('=') && valueFlags.has(tok) && i + 1 < rest.length) i++;
      continue;
    }
    const target = tok.startsWith('<') && tok.length > 1 ? tok.slice(1) : tok;
    if (!target || target === '-') continue;
    const hit = checkPathReadTarget(policy, target, { cwd });
    if (hit) return hit;
  }
  return null;
}

function checkBareSopsDecrypt(stageRaw, isPiped, bin, rest) {
  if (bin !== 'sops') return null;
  let isDecryptFlag = false;
  let outputTarget = null;
  let sub = null;
  let afterDoubleDash = false;
  for (let i = 0; i < rest.length; i++) {
    const tok = rest[i];
    if (!afterDoubleDash && tok === '--') { afterDoubleDash = true; continue; }
    if (!afterDoubleDash && tok.startsWith('-') && tok !== '-') {
      if (tok === '-d' || tok === '--decrypt') isDecryptFlag = true;
      else if (!tok.startsWith('--') && tok.includes('d') && !tok.includes('e')) isDecryptFlag = true;
      if (tok === '--output' && i + 1 < rest.length) outputTarget = rest[++i];
      else if (tok.startsWith('--output=')) outputTarget = tok.slice('--output='.length);
      else if (!tok.includes('=') && SOPS_VALUE_FLAGS.has(tok) && i + 1 < rest.length) i++;
      continue;
    }
    if (!sub) sub = tok;
  }
  if (sub === 'exec-env' || sub === 'exec-file') return null;
  if (!isDecryptFlag && sub !== 'decrypt') return null;
  if (outputTarget !== null && outputTarget !== '-' && outputTarget !== '') return null;
  if (isPiped || hasStdoutRedirect(stageRaw)) return null;
  return {
    decision: 'deny',
    reason:
      'Refusing bare `sops` decryption to terminal stdout. ' +
      'Use `sops exec-env` or `sops exec-file` (see `skills/secure-credential-handoff/SKILL.md`), or redirect to `/dev/null` if only validating decryption.',
  };
}

function checkBareEnvDump(bin, rest, isBareEnvDump) {
  const deny = (msg) => ({ decision: 'deny', reason: `${msg} See \`skills/secure-credential-handoff/SKILL.md\`.` });
  if (isBareEnvDump) return deny('Refusing unfiltered `env` command: printing environment variables exposes credentials in transcripts.');
  if (bin === 'printenv') {
    const hasHelp = rest.some((t) => t === '--help' || t === '--version');
    const varCount = rest.filter((t) => !t.startsWith('-')).length;
    if (!hasHelp && varCount === 0) return deny('Refusing bare `printenv`: printing all environment variables exposes credentials in transcripts.');
  }
  if (bin === 'export' && (rest.length === 0 || rest.some((t) => !t.startsWith('--') && t.startsWith('-') && t.includes('p')))) {
    return deny('Refusing `export -p`: printing exported variables exposes credentials in transcripts.');
  }
  return null;
}

function resolveStagePolicy(activeCwd, initialCwd, bin, rest, { homeDir, rigRoot, policyCache }) {
  const getPolicy = (dir) => {
    const key = path.resolve(dir);
    if (!policyCache.has(key)) policyCache.set(key, loadDenyPolicy({ cwd: key, homeDir, rigRoot }));
    return policyCache.get(key);
  };
  if (isDirectoryInRiggedRepo(activeCwd)) return getPolicy(activeCwd);
  if (isDirectoryInRiggedRepo(initialCwd)) return getPolicy(initialCwd);
  for (const tok of [...rest, bin].filter((t) => t && !t.startsWith('-'))) {
    const candidate = tok.startsWith('<') && tok.length > 1 ? tok.slice(1) : tok;
    if (isTargetInRiggedRepo(candidate, activeCwd, homeDir)) {
      const anc = existingAncestor(resolvePathInput(candidate, activeCwd, homeDir), activeCwd);
      if (anc) return getPolicy(anc);
    }
  }
  return null;
}

export function evaluateCommand(command, cwd = process.cwd(), options = {}, _depth = 0, _state = null) {
  if (typeof command !== 'string' || !command.trim() || _depth > 10) {
    return { decision: 'allow', reason: null };
  }
  const homeDir = options.homeDir ?? homedir();
  const rigRoot = options.rigRoot;
  const initialCwd = _state?.initialCwd ?? cwd;
  const policyCache = _state?.policyCache ?? new Map();
  let activeCwd = cwd;

  for (const list of splitCommandLists(stripHeredocs(command))) {
    if (list.stages.length === 1) {
      const cdTarget = parseCdSegment(list.stages[0]);
      if (cdTarget) {
        activeCwd = resolvePathInput(cdTarget, activeCwd, homeDir) || activeCwd;
        continue;
      }
    }
    for (let idx = 0; idx < list.stages.length; idx++) {
      const stageRaw = list.stages[idx];
      for (const sub of extractSubshells(stageRaw)) {
        const subRes = evaluateCommand(sub, activeCwd, options, _depth + 1, { initialCwd, policyCache });
        if (subRes.decision === 'deny') return subRes;
      }
      const tokens = tokenize(stageRaw);
      const { bin, rest, wrappers } = stripWrappers(tokens);
      const isBareEnvDump = !bin && wrappers.at(-1) === 'env' && !tokens.includes('--help') && !tokens.includes('--version');
      const nested = parseNestedCommand(bin ? [bin, ...rest] : tokens);
      if (nested) {
        const nestedRes = evaluateCommand(nested, activeCwd, options, _depth + 1, { initialCwd, policyCache });
        if (nestedRes.decision === 'deny') return nestedRes;
        continue;
      }
      const policy = resolveStagePolicy(activeCwd, initialCwd, bin, rest, { homeDir, rigRoot, policyCache });
      if (!policy) continue;
      const hit =
        checkShellFileRead(bin, rest, policy, activeCwd) ||
        checkBareSopsDecrypt(stageRaw, idx < list.stages.length - 1, bin, rest) ||
        checkBareEnvDump(bin, rest, isBareEnvDump);
      if (hit) return hit;
    }
  }
  return { decision: 'allow', reason: null };
}

export function evaluateToolCall(parsed, options = {}) {
  if (!parsed || typeof parsed !== 'object') return { decision: 'allow', reason: null };
  const cwd = (typeof parsed.cwd === 'string' && parsed.cwd.trim()) ? parsed.cwd : process.cwd();
  const homeDir = options.homeDir ?? homedir();
  const rigRoot = options.rigRoot;
  if (parsed.command?.trim()) return evaluateCommand(parsed.command, cwd, { homeDir, rigRoot });

  const toolName = parsed.toolName || '';
  const isSearch = SEARCH_TOOLS.has(toolName) || (!parsed.filePath && (Boolean(parsed.searchPath) || (parsed.searchGlobs?.length ?? 0) > 0));
  const targetPath = isSearch ? (parsed.searchPath || parsed.filePath) : (parsed.filePath || parsed.searchPath);

  const cwdRigged = isDirectoryInRiggedRepo(cwd);
  const targetRigged = targetPath ? isTargetInRiggedRepo(targetPath, cwd, homeDir) : false;
  if (!cwdRigged && !targetRigged) return { decision: 'allow', reason: null };

  const policyCwd = cwdRigged ? cwd : (existingAncestor(resolvePathInput(targetPath, cwd, homeDir), cwd) || cwd);
  const policy = loadDenyPolicy({ cwd: policyCwd, homeDir, rigRoot });
  if (isSearch) return evaluateSearchTool(policy, targetPath, parsed.searchGlobs, { cwd });
  if (targetPath) return checkPathReadTarget(policy, targetPath, { cwd }) ?? { decision: 'allow', reason: null };
  return { decision: 'allow', reason: null };
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  let parsed;
  try { parsed = readHookInput(); } catch { process.exit(0); }
  try {
    const res = evaluateToolCall(parsed);
    emitDecision(parsed.schema, res.decision, res.reason);
  } catch {
    emitDecision(parsed.schema, 'allow');
  }
}
