import path from 'node:path';

export const WRAPPERS = new Set(['sudo', 'env', 'nohup', 'time', 'command', 'exec']);
export const ASSIGN_RE = /^[A-Za-z_][A-Za-z0-9_]*=/;

function findUnquotedHeredocDelimiter(line) {
  let inSingle = false;
  let inDouble = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (!inDouble && ch === "'") { inSingle = !inSingle; continue; }
    if (!inSingle && ch === '"') { inDouble = !inDouble; continue; }
    if (!inSingle && ch === '\\') { i++; continue; }
    if (inSingle || inDouble) continue;
    if (ch === '#') break;
    if (ch === '<' && line[i + 1] === '<') {
      if (line[i + 2] === '<') {
        while (i + 1 < line.length && line[i + 1] === '<') i++;
        continue;
      }
      const m = /^<<-?\s*(?:'([^']+)'|"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))/.exec(line.slice(i));
      if (m) return m[1] ?? m[2] ?? m[3];
    }
  }
  return null;
}

/** Strips heredoc bodies while preserving command lines and heredoc headers. */
export function stripHeredocs(cmd) {
  if (typeof cmd !== 'string') return '';
  const out = [];
  let endToken = null;
  for (const line of cmd.split('\n')) {
    if (endToken !== null) {
      if (line.trim() === endToken) endToken = null;
      continue;
    }
    const delim = findUnquotedHeredocDelimiter(line);
    if (delim !== null) endToken = delim;
    out.push(line);
  }
  return out.join('\n');
}

/** Replaces single- and double-quoted literals with `""` so regex scans ignore quoted text. */
export function maskQuotes(s) {
  return typeof s === 'string' ? s.replace(/'[^']*'|"(?:\\.|[^"\\])*"/g, '""') : '';
}

function scanCommandSubstitutionEnd(str, idx) {
  let depth = 1;
  let j = idx + 2;
  let inDouble = false;
  while (j < str.length && depth > 0) {
    const c = str[j];
    if (!inDouble && c === "'") {
      j++;
      while (j < str.length && str[j] !== "'") j++;
      if (j < str.length) j++;
      continue;
    }
    if (c === '"') { inDouble = !inDouble; j++; continue; }
    if (c === '\\') { j += 2; continue; }
    if (c === '(') depth++;
    else if (c === ')' && --depth === 0) return j + 1;
    j++;
  }
  return j;
}

function scanBacktickEnd(str, idx) {
  let j = idx + 1;
  while (j < str.length) {
    if (str[j] === '\\') { j += 2; continue; }
    if (str[j] === '`') return j + 1;
    j++;
  }
  return j;
}

function readWordToken(str, startIdx) {
  let i = startIdx;
  let value = '';
  let hadQuotes = false;
  while (i < str.length && !/\s/.test(str[i])) {
    const ch = str[i];
    if (ch === "'") {
      hadQuotes = true;
      i++;
      while (i < str.length && str[i] !== "'") value += str[i++];
      if (i < str.length) i++;
    } else if (ch === '"') {
      hadQuotes = true;
      i++;
      while (i < str.length && str[i] !== '"') {
        if (str[i] === '\\' && i + 1 < str.length) {
          const next = str[i + 1];
          value += (next === '"' || next === '\\' || next === '`') ? next : str[i] + next;
          i += 2;
        } else {
          value += str[i++];
        }
      }
      if (i < str.length) i++;
    } else if (ch === '\\' && i + 1 < str.length) {
      value += str[i + 1];
      i += 2;
    } else if (ch === '$' && str[i + 1] === '(') {
      const end = scanCommandSubstitutionEnd(str, i);
      value += str.slice(i, end);
      i = end;
    } else if (ch === '`') {
      const end = scanBacktickEnd(str, i);
      value += str.slice(i, end);
      i = end;
    } else {
      value += ch;
      i++;
    }
  }
  return { value, nextIndex: i, hadContent: hadQuotes || i > startIdx };
}

/** Quote-aware shell word tokenizer. */
export function tokenize(seg) {
  if (typeof seg !== 'string') return [];
  const tokens = [];
  let i = 0;
  while (i < seg.length) {
    while (i < seg.length && /\s/.test(seg[i])) i++;
    if (i >= seg.length) break;
    const { value, nextIndex, hadContent } = readWordToken(seg, i);
    if (hadContent) tokens.push(value);
    i = nextIndex > i ? nextIndex : i + 1;
  }
  return tokens;
}

const WRAPPER_SPECS = {
  sudo: {
    shortVal: new Set('ugCDRTprtUhac'.split('')),
    longVal: new Set([
      '--user', '--group', '--close-from', '--chdir', '--chroot',
      '--command-timeout', '--prompt', '--role', '--type', '--other-user',
      '--host', '--auth-type', '--login-class',
    ]),
  },
  env: {
    shortVal: new Set('uCSa'.split('')),
    longVal: new Set(['--unset', '--chdir', '--split-string', '--argv0']),
    singleDash: true,
  },
  exec: { shortVal: new Set(['a']) },
  time: { shortVal: new Set(['f', 'o']), longVal: new Set(['--format', '--output']) },
  nohup: {},
  command: {},
};

/**
 * Strips leading env assignments, wrapper binaries (`sudo`, `env`, `nohup`, `time`, `command`, `exec`),
 * and their flags/option arguments (governed by docs/adr/0007-thin-ergonomic-bump-stops-over-userland-dlp.md).
 */
export function stripWrappers(tokens) {
  if (!Array.isArray(tokens)) {
    return { bin: null, rest: [], envAssignments: [], wrappers: [] };
  }
  let i = 0;
  const envAssignments = [];
  const wrappers = [];
  while (i < tokens.length) {
    const t = tokens[i];
    if (ASSIGN_RE.test(t)) { envAssignments.push(t); i++; continue; }
    const base = path.basename(t);
    if (!WRAPPERS.has(base)) break;

    if (base === 'command') {
      let j = i + 1;
      let isLookup = false;
      while (j < tokens.length) {
        const tok = tokens[j];
        if (tok === '--' || !tok.startsWith('-') || tok === '-') break;
        if (/^-[A-Za-z]*[vV]/.test(tok)) { isLookup = true; break; }
        j++;
      }
      if (isLookup) break;
    }

    wrappers.push(base);
    i++;
    const spec = WRAPPER_SPECS[base];
    while (i < tokens.length) {
      const tok = tokens[i];
      if (tok === '--') { i++; break; }
      if (tok === '-') {
        if (spec.singleDash) { i++; continue; }
        break;
      }
      if (!tok.startsWith('-')) break;
      if (tok.startsWith('--')) {
        if (!tok.includes('=') && spec.longVal?.has(tok) && i + 1 < tokens.length) i++;
        i++;
        continue;
      }
      if (spec.shortVal) {
        for (let c = 1; c < tok.length; c++) {
          if (spec.shortVal.has(tok[c])) {
            if (c === tok.length - 1 && i + 1 < tokens.length) i++;
            break;
          }
        }
      }
      i++;
    }
  }
  return {
    bin: tokens[i] ? path.basename(tokens[i]) : null,
    rest: tokens.slice(i + 1),
    envAssignments,
    wrappers,
  };
}

/** Returns the target directory if a segment or token list invokes `cd`, otherwise null. */
export function parseCdSegment(segOrTokens) {
  const tokens = Array.isArray(segOrTokens) ? segOrTokens : tokenize(segOrTokens);
  const { bin, rest } = stripWrappers(tokens);
  if (bin !== 'cd') return null;
  for (let i = 0; i < rest.length; i++) {
    if (rest[i] === '--') return rest[i + 1] ?? null;
    if (rest[i].startsWith('-')) continue;
    return rest[i];
  }
  return null;
}

/** Extracts nested command strings from `bash|sh|zsh|dash -c <cmd>` and `eval <cmd...>`. */
export function parseNestedCommand(segOrTokens) {
  const tokens = Array.isArray(segOrTokens) ? segOrTokens : tokenize(segOrTokens);
  const { bin, rest } = stripWrappers(tokens);
  if (!bin) return null;
  if (bin === 'bash' || bin === 'sh' || bin === 'zsh' || bin === 'dash') {
    for (let j = 0; j < rest.length - 1; j++) {
      if (rest[j] === '--') break;
      if (rest[j] === '-c' || /^-[A-Za-z]*c$/.test(rest[j])) return rest[j + 1];
    }
    return null;
  }
  return bin === 'eval' && rest.length > 0 ? rest.join(' ') : null;
}

/** Recursively extracts `$(...)` and backtick command substitutions outside single quotes. */
export function extractSubshells(str) {
  if (typeof str !== 'string') return [];
  const subshells = [];
  let i = 0;
  let inDouble = false;
  while (i < str.length) {
    const ch = str[i];
    if (!inDouble && ch === "'") {
      i++;
      while (i < str.length && str[i] !== "'") i++;
      if (i < str.length) i++;
    } else if (ch === '"') {
      inDouble = !inDouble;
      i++;
    } else if (ch === '\\') {
      i += 2;
    } else if (ch === '$' && str[i + 1] === '(') {
      const end = scanCommandSubstitutionEnd(str, i);
      subshells.push(str.slice(i + 2, end > i + 2 && str[end - 1] === ')' ? end - 1 : end));
      i = end;
    } else if (ch === '`') {
      const end = scanBacktickEnd(str, i);
      subshells.push(str.slice(i + 1, end > i + 1 && str[end - 1] === '`' ? end - 1 : end));
      i = end;
    } else {
      i++;
    }
  }
  return subshells;
}

function splitTopLevel(str, mode) {
  const parts = [];
  let start = 0;
  let i = 0;
  let atWordBoundary = true;
  const cut = (endIdx, step) => {
    const raw = str.slice(start, endIdx).trim();
    if (raw) parts.push(raw);
    i = endIdx + step;
    start = i;
    atWordBoundary = true;
  };
  while (i < str.length) {
    const ch = str[i];
    if (ch === "'") {
      i++;
      while (i < str.length && str[i] !== "'") i++;
      if (i < str.length) i++;
      atWordBoundary = false;
      continue;
    }
    if (ch === '"') {
      i++;
      while (i < str.length && str[i] !== '"') i += str[i] === '\\' ? 2 : 1;
      if (i < str.length) i++;
      atWordBoundary = false;
      continue;
    }
    if (ch === '\\') { i += 2; atWordBoundary = false; continue; }
    if (ch === '$' && str[i + 1] === '(') { i = scanCommandSubstitutionEnd(str, i); atWordBoundary = false; continue; }
    if (ch === '`') { i = scanBacktickEnd(str, i); atWordBoundary = false; continue; }
    if (ch === '#' && atWordBoundary) {
      const nl = str.indexOf('\n', i);
      if (mode === 'lists') {
        const raw = str.slice(start, i).trim();
        if (raw) parts.push(raw);
        if (nl === -1) { start = str.length; break; }
        start = i = nl + 1;
      } else {
        i = nl === -1 ? str.length : nl + 1;
      }
      atWordBoundary = true;
      continue;
    }
    if (mode === 'lists') {
      if (ch === ';' || ch === '\n') { cut(i, 1); continue; }
      if ((ch === '&' && str[i + 1] === '&') || (ch === '|' && str[i + 1] === '|')) { cut(i, 2); continue; }
      if (ch === '&') {
        const prev = i > 0 ? str[i - 1] : '';
        const next = str[i + 1] ?? '';
        if (next !== '>' && prev !== '>' && prev !== '<' && prev !== '|') { cut(i, 1); continue; }
      }
      if ((ch === '(' || ch === ')') && !(ch === '(' && (str[i - 1] === '$' || str[i - 1] === '<' || str[i - 1] === '>'))) {
        cut(i, 1);
        continue;
      }
    } else if (mode === 'pipeline') {
      if (ch === '|' && str[i + 1] === '|') { i += 2; atWordBoundary = true; continue; }
      if (ch === '|' && str[i + 1] === '&') { cut(i, 2); continue; }
      if (ch === '|' && str[i - 1] !== '>') { cut(i, 1); continue; }
    }
    atWordBoundary = /\s/.test(ch);
    i++;
  }
  const tail = str.slice(start).trim();
  if (tail) parts.push(tail);
  return parts;
}

/** Splits a shell command into command lists (`;`, `&&`, `||`, `&`, `\n`, `(...)`), each containing pipeline stage strings. */
export function splitCommandLists(cmd) {
  if (typeof cmd !== 'string' || !cmd.trim()) return [];
  return splitTopLevel(cmd, 'lists').map((raw) => ({
    raw,
    stages: splitTopLevel(raw, 'pipeline'),
  }));
}

/** Splits a shell command into flat trimmed stage strings across command-list and pipeline boundaries. */
export function splitSegments(cmd) {
  return splitCommandLists(cmd).flatMap((list) => list.stages);
}

/** Returns true if a single stage string contains an unquoted stdout redirection (`>`, `>>`, `>|`, `&>`, `&>>`, `1>`). */
export function hasStdoutRedirect(rawStage) {
  if (typeof rawStage !== 'string' || !rawStage.includes('>')) return false;
  let i = 0;
  let atWordBoundary = true;
  while (i < rawStage.length) {
    const ch = rawStage[i];
    if (ch === "'") { i++; while (i < rawStage.length && rawStage[i] !== "'") i++; if (i < rawStage.length) i++; atWordBoundary = false; continue; }
    if (ch === '"') { i++; while (i < rawStage.length && rawStage[i] !== '"') i += rawStage[i] === '\\' ? 2 : 1; if (i < rawStage.length) i++; atWordBoundary = false; continue; }
    if (ch === '\\') { i += 2; atWordBoundary = false; continue; }
    if (ch === '$' && rawStage[i + 1] === '(') { i = scanCommandSubstitutionEnd(rawStage, i); atWordBoundary = false; continue; }
    if (ch === '`') { i = scanBacktickEnd(rawStage, i); atWordBoundary = false; continue; }
    if (ch === '#' && atWordBoundary) break;
    if (ch === '>') {
      const prev = i > 0 ? rawStage[i - 1] : '';
      const beforePrev = i > 1 ? rawStage[i - 2] : '';
      const next = rawStage[i + 1] ?? '';
      if (prev === '<') { i++; continue; }
      if (/[0-9]/.test(prev) && (i === 1 || /[\s;|&()]/.test(beforePrev))) {
        if (prev === '1') return true;
        i++;
        continue;
      }
      if (next === '&') {
        const afterAmp = rawStage.slice(i + 2).trimStart();
        if (/^(?:\d+|-)(?:\s|$|[;|&)])/.test(afterAmp)) { i += 2; continue; }
        return true;
      }
      return true;
    }
    atWordBoundary = /\s/.test(ch);
    i++;
  }
  return false;
}
