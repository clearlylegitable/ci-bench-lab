import { spawn } from "node:child_process";
import { createHmac, randomBytes } from "node:crypto";
import { unlink, writeFile } from "node:fs/promises";
import os from "node:os";

const BASE = (process.env.BASE || "").replace(/\/$/, "");
const LANE = process.env.LANE;
const SECRET = process.env.MR_DISPATCH_KEY;

if (!BASE || !LANE || !SECRET) {
  console.error("BASE, LANE and MR_DISPATCH_KEY are required");
  process.exit(2);
}

const UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36";
const LM_API = { Referer: "https://lookmovie2.to/", "User-Agent": UA, Accept: "application/json" };
const LM_PLAYER = { Referer: "https://lookmovie2.to/", "User-Agent": UA };

const STARTED_AT = Date.now();
const WALL_BUDGET_MS = 100 * 60 * 1000;
const IDLE_EXIT_AFTER_MS = 3 * 60 * 1000;

function signed(method, path) {
  const ts = String(Date.now());
  const sig = createHmac("sha256", SECRET).update(`${ts}.${method}.${path}`).digest("hex");
  return { "X-Mr-Ts": ts, "X-Mr-Sig": sig };
}

async function call(method, path, body) {
  let lastErr;
  for (let attempt = 1; attempt <= 5; attempt++) {
    try {
      const res = await fetch(BASE + path, {
        method,
        headers: { ...signed(method, path), ...(body ? { "content-type": "application/json" } : {}) },
        body: body ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(30000),
      });
      if (!res.ok) throw new Error(`mirrorer answered ${res.status}`);
      return await res.json();
    } catch (e) {
      lastErr = e;
      await new Promise((r) => setTimeout(r, 1500 * attempt));
    }
  }
  throw lastErr;
}

function resolveUrl(base, maybeRelative) {
  return new URL(maybeRelative, base).href;
}

async function fetchText(url, headers) {
  const res = await fetch(url, { headers, signal: AbortSignal.timeout(20000) });
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return { text: await res.text(), finalUrl: res.url };
}

async function fetchJson(url, headers) {
  const { text } = await fetchText(url, headers);
  return JSON.parse(text);
}

function pickBySearch(items, title, tmdbId) {
  if (!items || items.length === 0) return null;
  const idOf = (it) => String(it.tmdb_id || it.tmdb_prefix || "");
  const byTmdb = items.find((it) => idOf(it) === String(tmdbId));
  if (byTmdb) return byTmdb;
  const wanted = title.trim().toLowerCase();
  const byTitle = items.filter((it) => !Number(idOf(it)) && (it.title || "").trim().toLowerCase() === wanted);
  return byTitle.length === 1 ? byTitle[0] : null;
}

function extractJsStringLiteral(html, varName) {
  const marker = `${varName}=`;
  const start = html.indexOf(marker);
  if (start < 0) return null;
  let i = start + marker.length;
  while (html[i] === " ") i++;
  const quote = html[i];
  if (quote !== "'" && quote !== '"') return null;
  i++;
  let out = "";
  while (i < html.length) {
    const c = html[i];
    if (c === "\\" && i + 1 < html.length) {
      out += html[i + 1];
      i += 2;
      continue;
    }
    if (c === quote) break;
    out += c;
    i++;
  }
  return out;
}

async function resolveLookMovieEpisodeId(title, tmdbId, season, episode) {
  const showData = await fetchJson(`https://lmscript.xyz/v1/shows?filters[q]=${encodeURIComponent(title)}`, LM_API);
  const show = pickBySearch(showData.items, title, tmdbId);
  if (!show || !show.slug) throw new Error("lookmovie: no show match");

  const { text: html } = await fetchText(`https://lookmovie2.to/shows/play/${show.slug}`, LM_PLAYER);
  const raw = extractJsStringLiteral(html, "window.seasons");
  if (!raw) throw new Error("lookmovie: could not find window.seasons on show page");
  const seasons = JSON.parse(raw);
  const seasonObj = seasons[String(season)];
  if (!seasonObj) throw new Error(`lookmovie: season ${season} not found`);
  const episodes = seasonObj.episodes;
  let ep = null;
  if (Array.isArray(episodes)) {
    ep = episodes.find((e) => String(e.episode_number ?? e.episode) === String(episode));
  } else if (episodes && typeof episodes === "object") {
    ep = episodes[String(episode)];
  }
  if (!ep || !ep.id_episode) throw new Error(`lookmovie: episode ${episode} not found in season ${season}`);
  return String(ep.id_episode);
}

async function resolveStreams(task) {
  if (task.mediaType === "movie") {
    const data = await fetchJson(`https://lmscript.xyz/v1/movies?filters[q]=${encodeURIComponent(task.title)}&expand=streams`, LM_API);
    const movie = pickBySearch(data.items, task.title, task.tmdbId);
    if (!movie || !movie.streams) throw new Error("lookmovie: no movie streams");
    return movie.streams;
  }
  const episodeId = await resolveLookMovieEpisodeId(task.title, task.tmdbId, task.season, task.episode);
  const data = await fetchJson(`https://lmscript.xyz/v1/episodes/view?id=${episodeId}&expand=streams`, LM_API);
  if (!data.streams) throw new Error("lookmovie: no episode streams");
  return data.streams;
}

const QUALITY_RANK = ["1080p", "720p", "480p", "360p"];

function selectQualities(streams, requested) {
  const available = QUALITY_RANK.filter((q) => streams[q]);
  if (available.length === 0) throw new Error("lookmovie: no usable quality for this title");
  const matched = requested.filter((q) => streams[q]);
  const chosen = matched.length > 0 ? matched : [available[0]];
  return chosen.sort((a, b) => QUALITY_RANK.indexOf(a) - QUALITY_RANK.indexOf(b)).map((q) => ({ quality: q, url: streams[q] }));
}

function parseM3u8(text, baseUrl) {
  const lines = text.split(/\r?\n/);
  const segments = [];
  let pendingDuration = null;
  for (const line of lines) {
    if (line.startsWith("#EXTINF:")) {
      pendingDuration = parseFloat(line.slice(8));
      continue;
    }
    if (!line || line.startsWith("#")) continue;
    segments.push({ duration: pendingDuration ?? 6, uri: resolveUrl(baseUrl, line.trim()) });
    pendingDuration = null;
  }
  return segments;
}

class Gate {
  constructor(n) {
    this.n = n;
    this.q = [];
  }
  async acquire() {
    if (this.n > 0) {
      this.n--;
      return;
    }
    await new Promise((r) => this.q.push(r));
  }
  release() {
    const next = this.q.shift();
    if (next) next();
    else this.n++;
  }
}

class PyWorker {
  constructor() {
    this.proc = null;
    this.pending = new Map();
    this.id = 1;
    this.buf = "";
  }
  start() {
    if (this.proc) return;
    this.proc = spawn("python3", ["uploader.py"], {
      stdio: ["pipe", "pipe", "inherit"],
      env: { HF_XET_HIGH_PERFORMANCE: "1", HF_HUB_DISABLE_PROGRESS_BARS: "1", ...process.env },
    });
    this.proc.stdout.on("data", (chunk) => {
      this.buf += chunk.toString();
      let i;
      while ((i = this.buf.indexOf("\n")) >= 0) {
        const line = this.buf.slice(0, i).trim();
        this.buf = this.buf.slice(i + 1);
        if (!line) continue;
        let m;
        try {
          m = JSON.parse(line);
        } catch {
          continue;
        }
        const p = this.pending.get(m.id);
        if (!p) continue;
        this.pending.delete(m.id);
        if (m.ok) p.resolve();
        else p.reject(new Error(m.error));
      }
    });
    this.proc.on("exit", () => {
      for (const p of this.pending.values()) p.reject(new Error("uploader exited"));
      this.pending.clear();
      this.proc = null;
    });
  }
  reset() {
    const p = this.proc;
    this.proc = null;
    this.buf = "";
    for (const pending of this.pending.values()) pending.reject(new Error("uploader reset"));
    this.pending.clear();
    if (p) {
      p.removeAllListeners("exit");
      p.stdout.removeAllListeners("data");
      p.kill();
    }
  }
  commit(req) {
    this.start();
    const id = this.id++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.proc.stdin.write(JSON.stringify({ id, ...req }) + "\n");
    });
  }
}

function directBlobUrl(repo, path) {
  return `https://huggingface.co/${repo}/resolve/${path}`;
}

async function downloadWithRetry(url, attempts = 6) {
  let lastErr;
  for (let i = 1; i <= attempts; i++) {
    try {
      const res = await fetch(url, { headers: { "User-Agent": UA, Referer: "https://lookmovie2.to/" }, signal: AbortSignal.timeout(20000) });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return Buffer.from(await res.arrayBuffer());
    } catch (e) {
      lastErr = e;
      await new Promise((r) => setTimeout(r, Math.min(500 * i, 3000)));
    }
  }
  throw lastErr;
}

// uploadSegments mirrors the batching architecture the original
// dispatch-worker uses -- a shared queue of downloaded-but-not-yet-committed
// segments is drained into batches of up to BATCH_FILES items (or
// BATCH_MB worth of bytes) per commit, and each commit is one POST to HF's
// bucket API regardless of how many files it carries. Committing one file
// per POST (the earlier version of this function) sends the exact same
// total bytes but as hundreds of individual API calls per episode instead
// of a handful of real batches -- HF's bucket endpoint rate-limits by
// request count, not bytes, so that was hammering it into 429s the
// original design never triggers.
const WORKERS = 8;
const BATCH_FILES = 192;
const BATCH_MB = 384;
const MIN_FILES = 16;
const MIN_MB = 64;
const AGE_MS = 1000;
const BACKLOG = 256;

async function uploadSegments(hf, segments, downloadConcurrency) {
  const workers = Array.from({ length: WORKERS }, () => new PyWorker());
  const idle = [...workers];
  const dlGate = new Gate(downloadConcurrency);
  const backlogGate = new Gate(BACKLOG);
  const results = new Array(segments.length);

  const queue = { items: [], bytes: 0, firstAt: 0 };
  let pumpTimer = null;

  function eligible(now) {
    if (queue.items.length === 0) return false;
    return queue.items.length >= MIN_FILES || queue.bytes >= MIN_MB * 1048576 || now - queue.firstAt >= AGE_MS;
  }

  function schedule(path, buf, onDone) {
    if (queue.items.length === 0) queue.firstAt = performance.now();
    queue.items.push({ path, buf, onDone });
    queue.bytes += buf.length;
    pump();
  }

  function pump() {
    const now = performance.now();
    while (idle.length > 0 && eligible(now)) {
      const batch = [];
      let bytes = 0;
      while (queue.items.length > 0 && batch.length < BATCH_FILES && bytes < BATCH_MB * 1048576) {
        const item = queue.items.shift();
        batch.push(item);
        bytes += item.buf.length;
      }
      queue.bytes -= bytes;
      queue.firstAt = now;
      void runBatch(idle.pop(), batch);
    }
    if (!pumpTimer && queue.items.length > 0) {
      pumpTimer = setTimeout(() => {
        pumpTimer = null;
        pump();
      }, 100);
    }
  }

  async function runBatch(worker, batch) {
    const temps = batch.map(() => `/tmp/mr_${randomBytes(8).toString("hex")}`);
    try {
      await Promise.all(batch.map((b, i) => writeFile(temps[i], b.buf)));
      let lastErr;
      for (let attempt = 1; attempt <= 4; attempt++) {
        try {
          await worker.commit({ repo: hf.repo, token: hf.token, items: batch.map((b, i) => ({ path: b.path, tempPath: temps[i] })) });
          lastErr = null;
          break;
        } catch (e) {
          lastErr = e;
          worker.reset();
          await new Promise((r) => setTimeout(r, 3000 * attempt));
        }
      }
      if (lastErr) throw lastErr;
      for (const b of batch) b.onDone(null);
    } catch (e) {
      for (const b of batch) b.onDone(e);
    } finally {
      await Promise.all(temps.map((t) => unlink(t).catch(() => {})));
      idle.push(worker);
      pump();
    }
  }

  await Promise.all(
    segments.map((seg, i) =>
      (async () => {
        await dlGate.acquire();
        let buf;
        try {
          buf = await downloadWithRetry(seg.uri);
        } finally {
          dlGate.release();
        }
        const path = randomBytes(16).toString("hex");
        await backlogGate.acquire();
        try {
          await new Promise((resolve, reject) => {
            schedule(path, buf, (err) => (err ? reject(err) : resolve()));
          });
        } finally {
          backlogGate.release();
        }
        results[i] = { duration: seg.duration, url: directBlobUrl(hf.repo, path) };
      })(),
    ),
  );
  for (const w of workers) w.reset();
  return results;
}

async function processTask(task) {
  const streams = await resolveStreams(task);
  const picked = selectQualities(streams, task.qualities);
  const tracks = [];
  for (const { quality, url } of picked) {
    const { text, finalUrl } = await fetchText(url, LM_PLAYER);
    const segments = parseM3u8(text, finalUrl);
    if (segments.length === 0) throw new Error(`lookmovie: ${quality} playlist has no segments`);
    const uploaded = await uploadSegments(task.hf, segments, task.tuning?.downloads || 16);
    tracks.push({ quality, segments: uploaded });
  }
  return tracks;
}

async function heartbeat(id) {
  try {
    await call("POST", `/api/dispatch/heartbeat/${LANE}`, { id });
  } catch {}
}

async function main() {
  console.log(`mirrorer worker starting, lane=${LANE}, cores=${os.cpus().length}`);
  let idleSince = null;
  for (;;) {
    if (Date.now() - STARTED_AT > WALL_BUDGET_MS) {
      console.log("wall budget reached, exiting cleanly");
      break;
    }
    let task;
    try {
      task = await call("GET", `/api/dispatch/next/${LANE}`);
    } catch (e) {
      console.error("poll failed:", e.message);
      await new Promise((r) => setTimeout(r, 5000));
      continue;
    }
    if (task.empty) {
      if (!idleSince) idleSince = Date.now();
      if (Date.now() - idleSince > IDLE_EXIT_AFTER_MS) {
        console.log("idle too long, exiting to free the runner");
        break;
      }
      await new Promise((r) => setTimeout(r, 5000));
      continue;
    }
    idleSince = null;
    const hbTimer = setInterval(() => void heartbeat(task.id), 20000);
    console.log(`task ${task.id}: ${task.title} ${task.mediaType === "tv" ? `S${task.season}E${task.episode}` : ""} qualities=${task.qualities}`);
    try {
      const tracks = await processTask(task);
      await call("POST", `/api/dispatch/finish/${LANE}`, { id: task.id, ok: true, tracks });
      console.log(`task ${task.id}: done`);
    } catch (e) {
      console.error(`task ${task.id}: failed: ${e.message}`);
      await call("POST", `/api/dispatch/finish/${LANE}`, { id: task.id, ok: false, error: String(e.message).slice(0, 400) }).catch(() => {});
    } finally {
      clearInterval(hbTimer);
    }
  }
}

main().catch((e) => {
  console.error("fatal:", e);
  process.exit(1);
});
