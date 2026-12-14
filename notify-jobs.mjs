#!/usr/bin/env node
/**
 * notify-jobs.mjs: email yourself the new postings career-ops finds.
 *
 * Fork-local script (listed in config/local-paths.txt, so update-system.mjs
 * never touches it). Schedule it four times a day, for example as a Coolify
 * Scheduled Task:
 *
 *   Command:   node /app/notify-jobs.mjs
 *   Frequency: 0 8,12,16,20 * * *
 *
 * or with cron on a plain Linux checkout:
 *
 *   0 8,12,16,20 * * * cd /path/to/career-ops && /usr/bin/node notify-jobs.mjs >> data/notify-jobs.log 2>&1
 *
 * Each run:
 *   1. runs the zero-token scanner (node scan.mjs --quiet), which appends new
 *      matching postings to data/pipeline.md and skips ones it has seen before;
 *   2. collects the open postings in data/pipeline.md not emailed yet;
 *   3. emails them through Resend's HTTPS API (no SMTP ports needed);
 *   4. remembers what it sent in data/notify-state.json.
 * It uses no Claude tokens and no npm packages beyond career-ops' own.
 *
 * Paths come from path-resolver.mjs, so CAREER_OPS_ROOT / CAREER_OPS_DATA_DIR,
 * the .career-ops-data marker and CAREER_OPS_PIPELINE work as everywhere else.
 *
 * Settings, read from the environment or from the .env file in the data root
 * (the same .env that scan.mjs reads):
 *   RESEND_API_KEY    required: an API key from resend.com
 *   NOTIFY_TO         required: where to send (comma-separated for several).
 *                     With Resend's built-in test sender this must be the
 *                     address your Resend account uses.
 *   NOTIFY_FROM       optional: default "career-ops <onboarding@resend.dev>"
 *   NOTIFY_MAX_JOBS   optional: most postings listed in one email (default 50)
 *   NOTIFY_SCAN_ARGS  optional: extra flags for scan.mjs, e.g. "--since 3"
 *
 * Flags:
 *   --dry-run     scan, then print the email instead of sending it
 *                 (nothing is marked as sent)
 *   --no-scan     skip the scan; email what is already pending
 *   --mark-seen   mark everything pending now as already emailed; send nothing
 *   --test-email  send a one-line test email and exit
 *   --help        show this text
 *
 * Exit codes: 0 ok, 1 email or state failure, 2 (or the scanner's own code)
 * when the scan failed but pending postings were still emailed, 64 bad flag.
 */

import { spawnSync } from 'node:child_process';
import {
  closeSync, existsSync, mkdirSync, openSync, readFileSync,
  statSync, unlinkSync, writeFileSync,
} from 'node:fs';
import { hostname } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { getCodeRoot, getDataRoot, resolvePipelinePath } from './path-resolver.mjs';
import { entryPosting, entryUrl, pipelineEntries } from './lib/pipeline-md.mjs';
import { renameSyncWithRetry } from './lib/rename-retry.mjs';

const FLAGS = ['--dry-run', '--no-scan', '--mark-seen', '--test-email', '--help', '-h'];
const args = new Set(process.argv.slice(2));
const LOCK_STALE_MS = 3 * 60 * 60 * 1000;
const SCAN_TIMEOUT_MS = 60 * 60 * 1000;

function stamp() { return `[notify-jobs ${new Date().toISOString()}]`; }
function log(msg) { console.log(`${stamp()} ${msg}`); }
function fail(msg, code = 1) {
  console.error(`${stamp()} ERROR: ${msg}`);
  process.exit(code);
}

for (const a of args) {
  if (!FLAGS.includes(a)) fail(`unknown flag ${a} (try --help)`, 64);
}
if (args.has('--help') || args.has('-h')) {
  const src = readFileSync(fileURLToPath(import.meta.url), 'utf8');
  const doc = /\/\*\*([\s\S]*?)\*\//.exec(src)?.[1] ?? '';
  console.log(doc.split('\n').map((l) => l.replace(/^ \* ?/, '')).join('\n').trim());
  process.exit(0);
}
const dryRun = args.has('--dry-run');

let ROOT;
try {
  ROOT = getDataRoot();
} catch (err) {
  fail(err.message);
}
// Same .env as scan.mjs: the data root's, never the caller's cwd.
try {
  const { config } = await import('dotenv');
  config({ path: path.join(ROOT, '.env'), quiet: true });
} catch {
  // dotenv is optional: the environment alone is enough
}
const CODE_ROOT = getCodeRoot();
const PIPELINE = resolvePipelinePath(ROOT);
const STATE = path.join(ROOT, 'data', 'notify-state.json');
const LOCK = path.join(ROOT, 'data', 'notify-jobs.lock');

// ── One run at a time (a slow scan must not overlap the next scheduled run)
let haveLock = false;
function acquireLock() {
  mkdirSync(path.dirname(LOCK), { recursive: true });
  try {
    const fd = openSync(LOCK, 'wx');
    writeFileSync(fd, `${process.pid}\n`);
    closeSync(fd);
    haveLock = true;
    return true;
  } catch (err) {
    if (err.code !== 'EEXIST') throw err;
    let age = 0;
    try { age = Date.now() - statSync(LOCK).mtimeMs; } catch { return acquireLock(); }
    if (age < LOCK_STALE_MS) return false;
    log('removing a stale lock left by an earlier run');
    try { unlinkSync(LOCK); } catch { /* already gone */ }
    return acquireLock();
  }
}
process.on('exit', () => {
  if (haveLock) { try { unlinkSync(LOCK); } catch { /* ignore */ } }
});

// ── Step 1: the zero-token scan
function runScan() {
  const scanFile = path.join(CODE_ROOT, 'scan.mjs');
  if (!existsSync(scanFile)) fail(`scan.mjs not found in ${CODE_ROOT}`);
  const extra = (process.env.NOTIFY_SCAN_ARGS || '').split(/\s+/).filter(Boolean);
  log(`scanning: node scan.mjs --quiet ${extra.join(' ')}`.trimEnd());
  const r = spawnSync(process.execPath, [scanFile, '--quiet', ...extra], {
    cwd: CODE_ROOT, stdio: 'inherit', timeout: SCAN_TIMEOUT_MS,
  });
  if (r.error) { log(`scan could not run: ${r.error.message}`); return 1; }
  if (r.signal) { log(`scan stopped by ${r.signal}`); return 1; }
  if (r.status !== 0) log(`scan exited with code ${r.status}; still emailing what is pending`);
  return r.status ?? 1;
}

// ── Step 2: open postings in data/pipeline.md, parsed with lib/pipeline-md.mjs
// Labeled trailing segments scan.mjs writes after the positional columns.
const LABEL_RE = /^(posted|trust|yrs|note|rank):\s*(.*)$/i;

function readOpenPostings(file) {
  if (!existsSync(file)) return [];
  const postings = [];
  const seen = new Set();
  for (const entry of pipelineEntries(readFileSync(file, 'utf8'))) {
    if (entry.finished) continue;                // checked, or under Processed
    const posting = entryPosting(entry);         // null: indented, expired, pre-screen discard
    const url = posting && entryUrl(entry);      // null for local:jds refs
    if (!url || seen.has(url)) continue;
    seen.add(url);
    const at = entry.cells.findIndex((cell) => cell.includes(url));
    const labels = {};
    const positional = [];
    for (const cell of entry.cells.slice(at + 1)) {
      const m = LABEL_RE.exec(cell);
      if (m) labels[m[1].toLowerCase()] = m[2].trim();
      else positional.push(cell);
    }
    postings.push({
      url,
      company: posting.company,
      title: posting.role,
      location: posting.location,
      comp: at === 0 ? (positional[3] || '') : '',  // 5th column of the URL-first shape
      posted: labels.posted || '',
    });
  }
  return postings;
}

// ── Step 4 helpers: what has been emailed already
function loadState() {
  if (!existsSync(STATE)) return new Set();
  try {
    const j = JSON.parse(readFileSync(STATE, 'utf8'));
    return new Set(Array.isArray(j.emailed) ? j.emailed : []);
  } catch (err) {
    fail(`cannot read ${STATE} (${err.message}). Fix it or delete it.`);
  }
}
function saveState(urls) {
  mkdirSync(path.dirname(STATE), { recursive: true });
  const tmp = `${STATE}.${process.pid}.tmp`;
  const doc = { version: 1, updated: new Date().toISOString(), emailed: [...urls] };
  writeFileSync(tmp, `${JSON.stringify(doc, null, 2)}\n`, { flush: true });
  renameSyncWithRetry(tmp, STATE);
}

// ── Step 3: build and send the email
const esc = (s) => String(s).replace(/[&<>"']/g,
  (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function buildEmail(jobs, max) {
  const shown = jobs.slice(0, max);
  const more = jobs.length - shown.length;
  const n = jobs.length;
  const companies = [...new Set(jobs.map((j) => j.company).filter(Boolean))];
  const named = companies.slice(0, 2).join(', ');
  const rest = companies.length - Math.min(2, companies.length);
  const subject = `career-ops: ${n} new job${n === 1 ? '' : 's'}`
    + (named ? ` (${named}${rest > 0 ? ` +${rest}` : ''})` : '');
  const host = hostname();
  const when = new Date().toLocaleString('en-GB', { dateStyle: 'medium', timeStyle: 'short' });
  const meta = (j) => [j.location, j.comp, j.posted && `posted ${j.posted}`].filter(Boolean);

  const rows = shown.map((j) => {
    const m = meta(j);
    return `<tr><td style="padding:12px 0;border-top:1px solid #e5e7eb">`
      + `<a href="${esc(j.url)}" style="font-size:16px;font-weight:600;color:#1d4ed8;text-decoration:none">${esc(j.title || j.url)}</a><br>`
      + `<span style="color:#111827">${esc(j.company || '')}</span>`
      + (m.length ? `<span style="color:#6b7280"> · ${m.map(esc).join(' · ')}</span>` : '')
      + `</td></tr>`;
  }).join('\n');

  const html = `<div style="font-family:-apple-system,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;max-width:680px;color:#111827">
<h2 style="margin:0 0 4px;font-size:20px">${n} new job${n === 1 ? '' : 's'} from career-ops</h2>
<p style="margin:0 0 16px;color:#6b7280;font-size:13px">Scanned on ${esc(host)}, ${esc(when)}</p>
<table role="presentation" cellpadding="0" cellspacing="0" style="border-collapse:collapse;width:100%">
${rows}
</table>
${more > 0 ? `<p style="color:#374151">+ ${more} more in data/pipeline.md</p>` : ''}
<p style="margin-top:20px;color:#6b7280;font-size:13px">To evaluate the ones you like against your CV, open Claude in your career-ops folder and run <code>/career-ops pipeline</code>.</p>
</div>`;

  const text = [
    `${n} new job${n === 1 ? '' : 's'} from career-ops (scanned on ${host}, ${when})`,
    '',
    ...shown.map((j) => {
      const m = meta(j);
      return `- ${j.title || '(no title)'} | ${j.company || '?'}${m.length ? ` | ${m.join(' | ')}` : ''}\n  ${j.url}`;
    }),
    ...(more > 0 ? ['', `+ ${more} more in data/pipeline.md`] : []),
    '',
    'To evaluate the ones you like, open Claude in your career-ops folder and run /career-ops pipeline.',
  ].join('\n');

  return { subject, html, text };
}

async function sendEmail({ subject, html, text }) {
  const key = process.env.RESEND_API_KEY?.trim();
  const to = (process.env.NOTIFY_TO || '').split(',').map((s) => s.trim()).filter(Boolean);
  const from = process.env.NOTIFY_FROM?.trim() || 'career-ops <onboarding@resend.dev>';
  if (!key) fail('RESEND_API_KEY is not set (environment or the data root\'s .env).');
  if (to.length === 0) fail('NOTIFY_TO is not set (environment or the data root\'s .env).');
  const res = await fetch('https://api.resend.com/emails', {
    method: 'POST',
    headers: { Authorization: `Bearer ${key}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ from, to, subject, html, text }),
    signal: AbortSignal.timeout(30_000),
  });
  if (!res.ok) {
    const body = (await res.text().catch(() => '')).slice(0, 500);
    throw new Error(`Resend answered HTTP ${res.status}: ${body}`);
  }
  const data = await res.json().catch(() => ({}));
  return { id: data.id || '?', to: to.join(', ') };
}

// ── Main
if (args.has('--test-email')) {
  try {
    const r = await sendEmail({
      subject: 'career-ops: test email',
      html: '<p>If you can read this, notify-jobs.mjs can reach your inbox.</p>',
      text: 'If you can read this, notify-jobs.mjs can reach your inbox.',
    });
    log(`test email sent to ${r.to} (id ${r.id})`);
    process.exit(0);
  } catch (err) {
    fail(`test email not sent: ${err.message}`);
  }
}

if (!acquireLock()) {
  log('an earlier run is still going; skipping this one');
  process.exit(0);
}

let scanStatus = 0;
if (!args.has('--no-scan') && !args.has('--mark-seen')) scanStatus = runScan();

const open = readOpenPostings(PIPELINE);
const openUrls = new Set(open.map((p) => p.url));
const emailedBefore = loadState();
// Forget postings that are no longer open, so the state file stays small.
const kept = new Set([...emailedBefore].filter((u) => openUrls.has(u)));

if (args.has('--mark-seen')) {
  for (const u of openUrls) kept.add(u);
  saveState(kept);
  log(`marked ${openUrls.size} open posting(s) as already emailed`);
  process.exit(0);
}

// Newest first: the scanner appends, so later lines are newer finds.
const fresh = open.filter((p) => !kept.has(p.url)).reverse();

if (fresh.length === 0) {
  log(`no new postings to email (${open.length} open in ${PIPELINE})`);
  if (!dryRun && kept.size !== emailedBefore.size) saveState(kept);
  process.exit(scanStatus);
}

const max = Math.max(1, Number.parseInt(process.env.NOTIFY_MAX_JOBS || '50', 10) || 50);
const email = buildEmail(fresh, max);

if (dryRun) {
  console.log(`\nSubject: ${email.subject}\n\n${email.text}\n`);
  log(`dry run: ${fresh.length} posting(s) would be emailed; nothing sent or marked`);
  process.exit(scanStatus);
}

try {
  const r = await sendEmail(email);
  log(`emailed ${fresh.length} new posting(s) to ${r.to} (id ${r.id})`);
} catch (err) {
  fail(`email not sent: ${err.message}. These postings stay queued for the next run.`);
}
for (const p of fresh) kept.add(p.url);
saveState(kept);
process.exit(scanStatus);
