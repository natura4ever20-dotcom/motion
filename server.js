// railway-github-ffmpeg
// POST /render            — старый синхронный рендер (оставлен)
// POST /jobs              — запустить рендер в фоне, вернуть job_id
// GET  /jobs/:id          — статус: running | done | error
// GET  /jobs/:id/result   — скачать готовый файл (после этого задача удаляется)
//
// body: { topic_title?, files: [{name,url}], script?, script_name?, out? }
// Auth (опционально): RENDER_TOKEN, заголовок Authorization: Bearer <RENDER_TOKEN>

import express from 'express';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import { promises as fs, createReadStream, createWriteStream } from 'node:fs';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import os from 'node:os';
import path from 'node:path';

const PORT = process.env.PORT || 8080;
const RENDER_TOKEN = process.env.RENDER_TOKEN || '';

// ── download a single public URL to a local path ─────────────────────────────
async function downloadUrl(url, destPath) {
  const resp = await fetch(url, { redirect: 'follow' });
  if (!resp.ok || !resp.body) {
    throw new Error(`download failed (${resp.status}) for ${url}`);
  }
  const ctype = resp.headers.get('content-type') || '';
  if (ctype.includes('text/html')) {
    const html = await resp.text();
    const formAction = html.match(/action="(https:\/\/drive\.usercontent\.google\.com\/download[^"]*)"/);
    if (formAction) {
      const params = {};
      const re = /name="([^"]+)"\s+value="([^"]*)"/g;
      let mm;
      while ((mm = re.exec(html)) !== null) params[mm[1]] = mm[2];
      const usp = new URLSearchParams(params);
      const retryUrl = formAction[1].replace(/&amp;/g, '&') + (formAction[1].includes('?') ? '&' : '?') + usp.toString();
      const r2 = await fetch(retryUrl, { redirect: 'follow' });
      if (!r2.ok || !r2.body) throw new Error(`download retry failed (${r2.status}) for ${url}`);
      await pipeline(Readable.fromWeb(r2.body), createWriteStream(destPath));
      return;
    }
    const m = html.match(/href="(\/uc\?export=download[^"]+)"/);
    if (m) {
      const retryUrl = 'https://drive.google.com' + m[1].replace(/&amp;/g, '&');
      const r2 = await fetch(retryUrl, { redirect: 'follow' });
      if (!r2.ok || !r2.body) throw new Error(`download retry failed (${r2.status}) for ${url}`);
      await pipeline(Readable.fromWeb(r2.body), createWriteStream(destPath));
      return;
    }
    throw new Error(`got HTML instead of file for ${url} (is it shared "anyone with link"?)`);
  }
  await pipeline(Readable.fromWeb(resp.body), createWriteStream(destPath));
}

// ── run a bash script ────────────────────────────────────────────────────────
function runScript(scriptPath, cwd) {
  return new Promise((resolve, reject) => {
    const child = spawn('bash', [scriptPath], { cwd, env: process.env });
    let stderr = '';
    child.stdout.on('data', (d) => process.stdout.write(d));
    child.stderr.on('data', (d) => {
      stderr += d.toString();
      process.stderr.write(d);
    });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code === 0) resolve();
      else reject(new Error('render script exited with code ' + code + '\n' + stderr.slice(-4000)));
    });
  });
}

const app = express();
app.use(express.json({ limit: '10mb' }));

function checkAuth(req, res) {
  if (!RENDER_TOKEN) return true;
  const hdr = req.get('authorization') || '';
  if (hdr === `Bearer ${RENDER_TOKEN}`) return true;
  res.status(401).json({ error: 'unauthorized' });
  return false;
}

app.get('/', (_req, res) => res.json({ ok: true, service: 'railway-github-ffmpeg' }));
app.get('/health', (_req, res) => res.json({ ok: true }));

// ── старый синхронный рендер (оставлен для совместимости) ────────────────────
app.post('/render', async (req, res) => {
  if (!checkAuth(req, res)) return;

  const { topic_title, files, script, script_name, out } = req.body || {};
  if (!Array.isArray(files) || files.length === 0) {
    return res.status(400).json({ error: 'files[] is required (array of { name, url })' });
  }
  const outName = (out && /^[\w.\-]+$/.test(out)) ? out : 'final.mp4';

  const work = await fs.mkdtemp(path.join(os.tmpdir(), 'render-'));
  console.log(`[render] topic="${topic_title || ''}" files=${files.length} out=${outName} work=${work}`);

  try {
    for (const f of files) {
      if (!f || !f.name || !f.url) continue;
      await downloadUrl(f.url, path.join(work, f.name));
      console.log(`[render] downloaded ${f.name}`);
    }

    let scriptToRun;
    if (typeof script === 'string' && script.trim()) {
      scriptToRun = 'run.sh';
      await fs.writeFile(path.join(work, scriptToRun), script, 'utf8');
    } else if (script_name) {
      scriptToRun = script_name;
    } else {
      const local = await fs.readdir(work);
      const shFiles = local.filter((n) => /\.sh$/i.test(n)).sort();
      scriptToRun = shFiles[shFiles.length - 1];
    }
    if (!scriptToRun) {
      return res.status(422).json({ error: 'no script to run (provide script, script_name, or a .sh file)' });
    }
    console.log(`[render] running ${scriptToRun}`);
    await runScript(path.join(work, scriptToRun), work);

    const finalPath = path.join(work, outName);
    try {
      await fs.access(finalPath);
    } catch {
      return res.status(500).json({ error: `render finished but ${outName} was not produced` });
    }

    res.setHeader('Content-Type', 'video/mp4');
    res.setHeader('Content-Disposition', `attachment; filename="${outName}"`);
    console.log(`[render] done -> streaming ${outName}`);
    await pipeline(createReadStream(finalPath), res);
  } catch (err) {
    console.error('[render] error:', err);
    if (!res.headersSent) res.status(500).json({ error: err.message });
    else res.end();
  } finally {
    fs.rm(work, { recursive: true, force: true }).catch(() => {});
  }
});

// ── асинхронные задачи ───────────────────────────────────────────────────────
const jobs = new Map(); // id -> { status, error, work, outName, startedAt }
let running = false;    // один рендер за раз, чтобы не упереться в память

async function runJob(id, { topic_title, files, script, script_name, out }) {
  const job = jobs.get(id);
  const outName = (out && /^[\w.\-]+$/.test(out)) ? out : 'final.mp4';
  job.outName = outName;
  try {
    job.work = await fs.mkdtemp(path.join(os.tmpdir(), 'render-'));
    console.log(`[job ${id}] topic="${topic_title || ''}" files=${files.length} out=${outName}`);
    for (const f of files) {
      if (!f || !f.name || !f.url) continue;
      await downloadUrl(f.url, path.join(job.work, f.name));
    }
    console.log(`[job ${id}] downloaded`);

    let scriptToRun = 'run.sh';
    if (typeof script === 'string' && script.trim()) {
      await fs.writeFile(path.join(job.work, scriptToRun), script, 'utf8');
    } else if (script_name) {
      scriptToRun = script_name;
    } else {
      const sh = (await fs.readdir(job.work)).filter((n) => /\.sh$/i.test(n)).sort();
      scriptToRun = sh[sh.length - 1];
    }
    if (!scriptToRun) throw new Error('no script to run (provide script, script_name, or a .sh file)');

    await runScript(path.join(job.work, scriptToRun), job.work);
    await fs.access(path.join(job.work, outName));
    job.status = 'done';
    console.log(`[job ${id}] done`);
  } catch (e) {
    job.status = 'error';
    job.error = String((e && e.message) || e).slice(0, 4000);
    console.error(`[job ${id}] error:`, job.error);
    if (job.work) fs.rm(job.work, { recursive: true, force: true }).catch(() => {});
  } finally {
    running = false;
  }
}

app.post('/jobs', (req, res) => {
  if (!checkAuth(req, res)) return;
  const { files } = req.body || {};
  if (!Array.isArray(files) || files.length === 0) {
    return res.status(400).json({ error: 'files[] is required (array of { name, url })' });
  }
  if (running) return res.status(409).json({ error: 'busy, a render is already running' });
  running = true;
  const id = crypto.randomUUID();
  jobs.set(id, { status: 'running', startedAt: Date.now() });
  runJob(id, req.body); // без await: рендер идёт в фоне
  res.status(202).json({ job_id: id, status: 'running' });
});

app.get('/jobs/:id', (req, res) => {
  if (!checkAuth(req, res)) return;
  const j = jobs.get(req.params.id);
  if (!j) return res.status(404).json({ error: 'unknown job' });
  res.json({ job_id: req.params.id, status: j.status, error: j.error || null });
});

app.get('/jobs/:id/result', async (req, res) => {
  if (!checkAuth(req, res)) return;
  const j = jobs.get(req.params.id);
  if (!j || j.status !== 'done') return res.status(409).json({ error: 'not ready' });
  try {
    res.setHeader('Content-Type', 'video/mp4');
    res.setHeader('Content-Disposition', `attachment; filename="${j.outName}"`);
    await pipeline(createReadStream(path.join(j.work, j.outName)), res);
    fs.rm(j.work, { recursive: true, force: true }).catch(() => {});
    jobs.delete(req.params.id);
  } catch (e) {
    console.error('[result] error:', e);
    if (!res.headersSent) res.status(500).json({ error: String(e.message || e) });
    else res.end();
  }
});

app.listen(PORT, () => console.log(`railway-github-ffmpeg listening on :${PORT}`));
