/**
 * bilibili-worker — download worker for Sanjip's Bilibili downloader app.
 *
 * Runs on Render's free tier (Singapore). The phone app calls this worker;
 * the worker resolves any Bilibili link, lists qualities, and streams a
 * merged MP4 (ffmpeg, video+audio, stream-copy) straight to the phone.
 *
 * Hard constraints (Render free tier): 0.1 CPU / 512 MB RAM, ~5 GB
 * bandwidth/month, sleeps after 15 min idle. So: NEVER write video/audio/
 * merged files to disk, NEVER hold a whole file in memory — pure streaming.
 *
 * Security: SESSDATA arrives per-request (query param or x-sessdata header),
 * is used only for that request's Bilibili call, and is NEVER logged, NEVER
 * stored on disk, and NEVER appears in any error message or log line.
 * No Bilibili password is ever asked for or handled.
 *
 * Endpoints:
 *   GET  /health    -> {"ok":true}
 *   GET  /usage     -> in-memory byte counter (resets on restart)
 *   POST /resolve   -> {"url": "<any bilibili link>"} -> video metadata
 *   GET  /formats   -> ?aid= | ?ep_id= | ?bvid= &cid= [&sessdata=] -> quality list
 *   GET  /download  -> ?aid= | ?ep_id= | ?bvid= &cid= &quality= [&sessdata=]
 *                      -> streamed merged MP4
 */

'use strict';

const express = require('express');
const { spawn } = require('child_process');

const PORT = parseInt(process.env.PORT || '3000', 10);
const WORKER_KEY = process.env.WORKER_KEY || ''; // optional shared secret
const DOWNLOAD_TIMEOUT_MS = 30 * 60 * 1000; // 30 min overall cap per download
const FETCH_TIMEOUT_MS = 20 * 1000;

const UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ' +
  '(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36';
const TV_API = 'https://api.bilibili.tv/intl/gateway';
const TV_REFERER = 'https://www.bilibili.tv/';
const COM_REFERER = 'https://www.bilibili.com/';
const COM_API = 'https://api.bilibili.com';

// ---------------------------------------------------------------------------
// tiny usage counters (in-memory only — reset on restart, see /usage + README)
// ---------------------------------------------------------------------------
const usage = {
  startedAt: new Date().toISOString(),
  bytesServed: 0,
  downloadsStarted: 0,
  downloadsFinished: 0,
  resolves: 0,
  formatsCalls: 0,
};

// ---------------------------------------------------------------------------
// logging — NEVER log query strings, headers, or anything that could carry
// a SESSDATA value. Only aid/ep_id/type/quality labels are ever logged.
// ---------------------------------------------------------------------------
function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

// ---------------------------------------------------------------------------
// errors
// ---------------------------------------------------------------------------
class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

function regionError(code) {
  return new ApiError(
    403,
    'region_restricted',
    'Bilibili says this video is not available from this server\u2019s region ' +
      `(code ${code}). The video may be licensed only for certain countries. ` +
      'Check whether it plays on bilibili.tv in your browser; if it does not play there either, the video itself is region-locked.',
  );
}

function loginError() {
  return new ApiError(
    401,
    'login_required',
    'This video needs a logged-in Bilibili account. Paste your SESSDATA in the app\u2019s login and try again.',
  );
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------
const TRACKING_PARAMS = new Set([
  'si', 'share_source', 'share_medium', 'vd_source', 'spm_id_from',
  'bbid', 'ts', 'from', 'jump_type', 's_locale',
]);

function decodeEntities(s) {
  return String(s)
    .replace(/&amp;/g, '&')
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>');
}

function isoDurationToSeconds(iso) {
  // PT1H2M3S / PT45M10S / PT30S
  const m = /^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$/.exec(String(iso || '').trim());
  if (!m) return null;
  const s = (parseInt(m[1] || '0', 10) * 3600)
    + (parseInt(m[2] || '0', 10) * 60)
    + parseInt(m[3] || '0', 10);
  return s > 0 ? s : null;
}

function sanitizeFilename(title) {
  const base = String(title || 'bilibili-video')
    .replace(/[<>:"/\\|?*\x00-\x1f]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 80) || 'bilibili-video';
  return base;
}

function contentDisposition(title) {
  const safe = sanitizeFilename(title).replace(/"/g, '');
  const encoded = encodeURIComponent(`${safe}.mp4`);
  return `attachment; filename="${safe}.mp4"; filename*=UTF-8''${encoded}`;
}

// SESSDATA: per-request only. Query param `sessdata` or header `x-sessdata`.
function getSessdata(req) {
  const fromHeader = req.get('x-sessdata');
  if (fromHeader && fromHeader.trim()) return fromHeader.trim();
  const fromQuery = req.query && req.query.sessdata;
  if (typeof fromQuery === 'string' && fromQuery.trim()) return fromQuery.trim();
  return '';
}

// Strip a SESSDATA value out of a string (defence in depth — it must never
// reach a log line or an error message even by accident).
function scrub(str, sessdata) {
  if (!str) return str;
  let out = String(str);
  if (sessdata) out = out.split(sessdata).join('[sessdata]');
  // also scrub anything that looks like a session cookie value
  out = out.replace(/SESSDATA=[^;\s&"']+/gi, 'SESSDATA=[hidden]');
  // and strip signed stream URLs from ffmpeg stderr before showing it
  out = out.replace(/https?:\/\/\S+/g, '[url]');
  return out;
}

async function fetchJson(url, { headers = {}, sessdata = '' } = {}) {
  const res = await fetch(url, {
    headers: { 'User-Agent': UA, ...headers },
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
  });
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch (_) { /* not JSON (e.g. WAF page) */ }
  return { status: res.status, json, text };
}

async function fetchText(url, { headers = {} } = {}) {
  const res = await fetch(url, {
    headers: { 'User-Agent': UA, ...headers },
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
  });
  const text = await res.text();
  return { status: res.status, text };
}

// ---------------------------------------------------------------------------
// link resolution — server-side GET only (never HEAD: bili.im answers 405),
// follow up to 5 redirects, capture the final URL.
// ---------------------------------------------------------------------------
async function resolveRedirects(startUrl, maxHops = 5) {
  let current = startUrl;
  for (let hop = 0; hop <= maxHops; hop++) {
    const res = await fetch(current, {
      method: 'GET',
      redirect: 'manual',
      headers: { 'User-Agent': UA, Accept: 'text/html,application/xhtml+xml' },
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    });
    if (res.status >= 300 && res.status < 400) {
      const loc = res.headers.get('location');
      if (res.body) { try { await res.body.cancel(); } catch (_) {} }
      if (!loc) return { url: current, status: res.status };
      current = new URL(loc, current).toString();
      continue;
    }
    if (res.body) { try { await res.body.cancel(); } catch (_) {} }
    return { url: current, status: res.status };
  }
  throw new ApiError(400, 'too_many_redirects', 'This link redirects too many times. The short link may be broken.');
}

// ---------------------------------------------------------------------------
// URL parsing — the rules from research §10. Host decides the API family.
// Returns a parsed object or throws an ApiError with a HUMAN reason
// (never a generic "give the correct link").
// ---------------------------------------------------------------------------
function parseBilibiliUrl(finalUrl) {
  const u = new URL(finalUrl);
  u.hash = '';
  for (const p of [...u.searchParams.keys()]) {
    if (TRACKING_PARAMS.has(p)) u.searchParams.delete(p);
  }
  let host = u.hostname.toLowerCase().replace(/^www\./, '');
  if (host === 'm.bilibili.com') host = 'bilibili.com';

  if (host === 'bili.im' || host === 'b23.tv') {
    throw new ApiError(
      400, 'short_link_expired',
      'This short link is expired or invalid — it did not lead to any video. Please copy a fresh link from the Bilibili app or website.',
    );
  }

  const part = u.searchParams.get('p') ? parseInt(u.searchParams.get('p'), 10) : 1;

  // locale segment (e.g. /en/, /th/, /zh-Hans/) — ignored everywhere
  let segs = u.pathname.split('/').filter(Boolean);
  if (segs.length && /^[a-z]{2}(-[A-Za-z]{2})?$/.test(segs[0])) segs = segs.slice(1);

  // ---- bilibili.tv ----
  if (host === 'bilibili.tv') {
    if (segs[0] === 'video' && /^\d+$/.test(segs[1] || '')) {
      return { type: 'tv', aid: segs[1] };
    }
    if (segs[0] === 'play' && /^\d+$/.test(segs[1] || '')) {
      if (/^\d+$/.test(segs[2] || '')) {
        return { type: 'tv', season_id: segs[1], ep_id: segs[2] };
      }
      return { type: 'tv', season_id: segs[1] };
    }
    if (segs[0] === 'media' && /^\d+$/.test(segs[1] || '')) {
      return { type: 'tv', season_id: segs[1] };
    }
    if (['space', 'account', 'user', 'live'].includes(segs[0])) {
      throw new ApiError(400, 'not_a_video', 'This is a channel/profile page, not a video. Open the video itself and copy its link.');
    }
    throw new ApiError(400, 'not_a_video', 'This Bilibili TV link does not point to a video. Open the video itself and copy its link.');
  }

  // ---- bilibili.com ----
  if (host === 'bilibili.com' || host === 'player.bilibili.com') {
    if (host === 'player.bilibili.com') {
      if (u.searchParams.get('aid')) return { type: 'com', aid: u.searchParams.get('aid') };
      if (u.searchParams.get('bvid')) return { type: 'com', bvid: u.searchParams.get('bvid') };
      throw new ApiError(400, 'not_a_video', 'This embed link has no video id. Open the video itself and copy its link.');
    }
    if (segs[0] === 'video' && segs[1]) {
      if (/^BV[0-9A-Za-z]+$/.test(segs[1])) return { type: 'com', bvid: segs[1], part };
      const av = /^av(\d+)$/.exec(segs[1]);
      if (av) return { type: 'com', aid: av[1], part };
    }
    if (segs[0] === 'festival' && u.searchParams.get('bvid')) {
      return { type: 'com', bvid: u.searchParams.get('bvid') };
    }
    if (segs[0] === 'bangumi' || segs[0] === 'cheese') {
      if (segs[1] === 'play' && segs[2]) {
        if (segs[2].startsWith('ep')) return { type: 'com', pgc_ep_id: segs[2].slice(2) };
        if (segs[2].startsWith('ss')) return { type: 'com', pgc_season_id: segs[2].slice(2) };
      }
      if (segs[1] === 'media' && segs[2] && segs[2].startsWith('md')) {
        return { type: 'com', pgc_media_id: segs[2].slice(2) };
      }
    }
    if (['space', 'account', 'user', 'live', 'read', 'topic'].includes(segs[0])) {
      throw new ApiError(400, 'not_a_video', 'This is a channel/article page, not a video. Open the video itself and copy its link.');
    }
    throw new ApiError(400, 'not_a_video', 'This Bilibili link does not point to a video. Open the video itself and copy its link.');
  }

  throw new ApiError(
    400, 'not_bilibili',
    'This is not a Bilibili link. Paste a link from bilibili.tv, bilibili.com, bili.im or b23.tv.',
  );
}

// Accepts: full URLs, bare BV…, av123, or a bare numeric id.
function normalizeInput(raw) {
  const input = String(raw || '').trim();
  if (!input) throw new ApiError(400, 'empty_link', 'Paste a Bilibili link first.');
  if (/^BV[0-9A-Za-z]{10}$/.test(input)) return { bare: true, parsed: { type: 'com', bvid: input } };
  const av = /^av(\d+)$/i.exec(input);
  if (av) return { bare: true, parsed: { type: 'com', aid: av[1] } };
  if (/^\d+$/.test(input)) {
    // long number = bilibili.tv aid, short number = bilibili.com av id
    return input.length >= 10
      ? { bare: true, parsed: { type: 'tv', aid: input } }
      : { bare: true, parsed: { type: 'com', aid: input } };
  }
  const url = /^https?:\/\//i.test(input) ? input : `https://${input}`;
  return { bare: false, url };
}

// ---------------------------------------------------------------------------
// metadata
// ---------------------------------------------------------------------------
function extractPageMeta(html) {
  const meta = { title: null, thumbnail: null, duration: null };

  // JSON-LD (VideoObject) — present on bilibili.tv pages
  const ld = html.match(/<script[^>]*type=["']application\/ld\+json["'][^>]*>([\s\S]*?)<\/script>/i);
  if (ld) {
    try {
      const data = JSON.parse(ld[1].trim());
      const obj = Array.isArray(data) ? data[0] : data;
      if (obj) {
        if (obj.name) meta.title = decodeEntities(obj.name).replace(/\s*\|\s*bilibili\s*$/i, '').trim();
        if (obj.thumbnailUrl) meta.thumbnail = Array.isArray(obj.thumbnailUrl) ? obj.thumbnailUrl[0] : obj.thumbnailUrl;
        if (obj.duration) meta.duration = isoDurationToSeconds(obj.duration);
      }
    } catch (_) { /* ignore broken JSON-LD */ }
  }

  const og = (prop) => {
    const m = html.match(new RegExp(`<meta[^>]*property=["']${prop}["'][^>]*content=["']([^"']*)["']`, 'i'))
      || html.match(new RegExp(`<meta[^>]*content=["']([^"']*)["'][^>]*property=["']${prop}["']`, 'i'));
    return m ? decodeEntities(m[1]) : null;
  };
  if (!meta.title) meta.title = og('og:title');
  if (meta.title) meta.title = meta.title.replace(/\s*\|\s*bilibili\s*$/i, '').trim();
  if (!meta.thumbnail) meta.thumbnail = og('og:image');
  if (!meta.duration) {
    const d = og('og:video:duration');
    if (d && /^\d+$/.test(d)) meta.duration = parseInt(d, 10);
  }
  if (!meta.title) {
    const t = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
    if (t) {
      meta.title = decodeEntities(t[1])
        .replace(/\s*[-_–—]\s*(哔哩哔哩|bilibili|Bilibili).*$/i, '')
        .trim();
    }
  }
  // last-resort duration heuristic: a "duration":<seconds> embedded in the
  // page shell (display-only; null is fine if absent)
  if (!meta.duration) {
    const dm = html.match(/"duration"\s*:\s*(\d+)/);
    if (dm) {
      const s = parseInt(dm[1], 10);
      if (s > 0 && s < 24 * 3600) meta.duration = s;
    }
  }
  return meta;
}

async function fetchTvMetadata(parsed, finalUrl) {
  const { text } = await fetchText(finalUrl, { headers: { Referer: TV_REFERER } });
  const meta = extractPageMeta(text || '');
  return meta;
}

async function fetchComView({ bvid, aid }) {
  const q = bvid ? `bvid=${encodeURIComponent(bvid)}` : `aid=${encodeURIComponent(aid)}`;
  const { status, json } = await fetchJson(
    `${COM_API}/x/web-interface/view?${q}`,
    { headers: { Referer: COM_REFERER } },
  );
  if (status === 200 && json && json.code === 0 && json.data) {
    const d = json.data;
    return {
      title: d.title || null,
      thumbnail: d.pic || null,
      duration: d.duration || null,
      aid: String(d.aid),
      bvid: d.bvid,
      cid: d.cid,
      pages: (d.pages || []).map((p) => ({ cid: String(p.cid), part: p.page, title: p.part, duration: p.duration })),
    };
  }
  return null;
}

async function fetchPgcSeason({ season_id, ep_id }) {
  const q = season_id ? `season_id=${encodeURIComponent(season_id)}` : `ep_id=${encodeURIComponent(ep_id)}`;
  const { status, json } = await fetchJson(
    `${COM_API}/pgc/view/web/season?${q}`,
    { headers: { Referer: COM_REFERER } },
  );
  if (status === 200 && json && json.code === 0 && json.data) {
    const d = json.data;
    const episodes = (d.episodes || []).map((e, i) => ({
      ep_id: String(e.id),
      title: e.title || e.long_title || `Episode ${i + 1}`,
      index: i + 1,
      bvid: e.bvid || null,
      cid: e.cid ? String(e.cid) : null,
    }));
    return {
      title: d.title || null,
      thumbnail: d.cover || null,
      season_id: String(d.season_id || season_id || ''),
      episodes,
      current_ep_id: ep_id ? String(ep_id) : (episodes[0] ? episodes[0].ep_id : null),
    };
  }
  return null;
}

async function fetchTvEpisodes(season_id) {
  const { status, json } = await fetchJson(
    `${TV_API}/web/v2/ogv/play/episodes?season_id=${encodeURIComponent(season_id)}&platform=web`,
    { headers: { Referer: TV_REFERER } },
  );
  if (status === 200 && json && json.code === 0 && json.data) {
    const list = json.data.episodes || json.data.list || [];
    return list.map((e, i) => ({
      ep_id: String(e.id || e.episode_id),
      title: e.title || e.long_title || `Episode ${i + 1}`,
      index: i + 1,
    }));
  }
  return [];
}

// ---------------------------------------------------------------------------
// resolve a parsed link into full metadata (title/thumbnail/duration/etc.)
// ---------------------------------------------------------------------------
async function resolveMetadata(parsed, finalUrl) {
  if (parsed.type === 'tv') {
    if (parsed.aid) {
      const meta = await fetchTvMetadata(parsed, finalUrl);
      return { type: 'tv', aid: parsed.aid, title: meta.title, thumbnail: meta.thumbnail, duration: meta.duration, url: finalUrl };
    }
    if (parsed.ep_id) {
      // episode page metadata + season episode list (best effort)
      const meta = await fetchTvMetadata(parsed, finalUrl).catch(() => ({ title: null, thumbnail: null, duration: null }));
      const episodes = await fetchTvEpisodes(parsed.season_id).catch(() => []);
      const ep = episodes.find((e) => e.ep_id === String(parsed.ep_id));
      return {
        type: 'tv', ep_id: String(parsed.ep_id), season_id: String(parsed.season_id),
        title: (ep && ep.title) || meta.title, thumbnail: meta.thumbnail,
        duration: meta.duration, episodes, url: finalUrl,
      };
    }
    // series page: episode list, default to episode 1
    const episodes = await fetchTvEpisodes(parsed.season_id).catch(() => []);
    const meta = await fetchTvMetadata(parsed, finalUrl).catch(() => ({ title: null, thumbnail: null, duration: null }));
    return {
      type: 'tv', season_id: String(parsed.season_id),
      ep_id: episodes.length ? episodes[0].ep_id : null,
      title: meta.title, thumbnail: meta.thumbnail, duration: meta.duration,
      episodes, url: finalUrl,
    };
  }

  // ---- .com ----
  if (parsed.pgc_ep_id || parsed.pgc_season_id) {
    const season = await fetchPgcSeason({ season_id: parsed.pgc_season_id, ep_id: parsed.pgc_ep_id });
    if (!season) {
      throw new ApiError(502, 'metadata_failed', 'Could not read this series from Bilibili. The link may be wrong or Bilibili may be blocking this server right now.');
    }
    const epId = parsed.pgc_ep_id || season.current_ep_id;
    const ep = (season.episodes || []).find((e) => e.ep_id === String(epId));
    return {
      type: 'com', ep_id: epId, season_id: season.season_id,
      bvid: ep ? ep.bvid : null, cid: ep ? ep.cid : null,
      title: season.title, thumbnail: season.thumbnail, duration: null,
      episodes: season.episodes, url: finalUrl,
    };
  }
  if (parsed.pgc_media_id) {
    const { text } = await fetchText(`https://www.bilibili.com/bangumi/media/md${parsed.pgc_media_id}`, { headers: { Referer: COM_REFERER } });
    const m = (text || '').match(/"season_id"\s*:\s*(\d+)/);
    if (!m) {
      throw new ApiError(502, 'metadata_failed', 'Could not read this series page from Bilibili. Try an episode link (ep…) instead of the series page.');
    }
    const season = await fetchPgcSeason({ season_id: m[1] });
    if (!season) {
      throw new ApiError(502, 'metadata_failed', 'Could not read this series from Bilibili. The link may be wrong or Bilibili may be blocking this server right now.');
    }
    return {
      type: 'com', season_id: season.season_id, ep_id: season.current_ep_id,
      title: season.title, thumbnail: season.thumbnail, duration: null,
      episodes: season.episodes, url: finalUrl,
    };
  }
  // plain .com video
  const view = await fetchComView(parsed);
  if (view) {
    let cid = view.cid;
    if (parsed.part && parsed.part > 1 && view.pages) {
      const pg = view.pages.find((p) => p.part === parsed.part);
      if (pg) cid = pg.cid;
    }
    const page = view.pages ? view.pages.find((p) => String(p.cid) === String(cid)) : null;
    return {
      type: 'com', bvid: view.bvid, aid: view.aid, cid: String(cid),
      part: parsed.part || 1, title: view.title, thumbnail: view.thumbnail,
      duration: page ? page.duration : view.duration,
      pages: view.pages, url: finalUrl,
    };
  }
  // view API blocked (WAF) — fall back to page scrape
  const { text } = await fetchText(finalUrl, { headers: { Referer: COM_REFERER } });
  const meta = extractPageMeta(text || '');
  if (!meta.title) {
    throw new ApiError(502, 'metadata_failed', 'Bilibili is blocking this server right now (its anti-bot page). Wait a few minutes and try again.');
  }
  return {
    type: 'com', bvid: parsed.bvid || null, aid: parsed.aid || null,
    cid: null, part: parsed.part || 1, title: meta.title,
    thumbnail: meta.thumbnail, duration: meta.duration, url: finalUrl,
  };
}

// ---------------------------------------------------------------------------
// formats — quality list. Internal form keeps `url` (needed by /download);
// the public /formats response strips it.
// ---------------------------------------------------------------------------
const COM_QN_LABELS = {
  16: '360p', 32: '480p', 64: '720p', 74: '720p60', 80: '1080p',
  112: '1080p+', 116: '1080p60', 120: '4K', 125: 'HDR10',
  126: 'Dolby Vision', 127: '8K',
};

function stripUrls(list) {
  return list.map(({ url, ...rest }) => rest);
}

async function getTvFormats({ aid, ep_id, sessdata }) {
  const q = ep_id
    ? `ep_id=${encodeURIComponent(ep_id)}`
    : `aid=${encodeURIComponent(aid)}`;
  const headers = { Referer: TV_REFERER };
  if (sessdata) headers.Cookie = `SESSDATA=${sessdata}`;
  const { status, json } = await fetchJson(
    `${TV_API}/web/playurl?platform=web&${q}`,
    { headers, sessdata },
  );
  if (!json || typeof json.code !== 'number') {
    throw new ApiError(502, 'bad_response', 'Bilibili gave an unreadable answer. Try again in a minute.');
  }
  if (json.code !== 0) {
    if (json.code === 10015001 || json.code === 10004001) throw regionError(json.code);
    if ([10004004, 10004005, 10023006].includes(json.code)) throw loginError();
    throw new ApiError(502, 'bilibili_error', `Bilibili error ${json.code}: ${json.message || 'unknown error'}`);
  }
  const playurl = (json.data && json.data.playurl) || {};
  const videos = (playurl.video || []).map((v, i) => {
    const r = v.video_resource || {};
    return {
      id: i,
      label: (v.stream_info && v.stream_info.desc_words) || `${r.width}x${r.height}`,
      width: r.width || null,
      height: r.height || null,
      bandwidth: r.bandwidth || null,
      size: r.size || null,
      codecs: r.codecs || null,
      url: r.url,
    };
  }).sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
  const audio = (playurl.audio_resource || []).map((a, i) => ({
    id: i,
    label: a.bandwidth ? `Audio ${Math.round(a.bandwidth / 1000)} kbps` : 'Audio',
    bandwidth: a.bandwidth || null,
    size: a.size || null,
    codecs: a.codecs || null,
    url: a.url,
  })).sort((a, b) => (b.bandwidth || 0) - (a.bandwidth || 0));
  if (!videos.length) {
    throw new ApiError(502, 'no_formats', 'Bilibili returned no video streams for this video.');
  }
  return { formats: videos, audio };
}

async function getComFormats({ bvid, aid, cid, sessdata }) {
  let viewCid = cid;
  let duration = null;
  if (!viewCid) {
    const view = await fetchComView({ bvid, aid });
    if (!view) {
      throw new ApiError(502, 'metadata_failed', 'Could not read this video from Bilibili (its anti-bot page). Wait a few minutes and try again.');
    }
    viewCid = view.cid;
    duration = view.duration;
    bvid = view.bvid;
    aid = view.aid;
  }
  const q = new URLSearchParams({
    bvid: bvid || '',
    cid: String(viewCid),
    qn: '120', fnval: '4048', fnver: '0', fourk: '1',
  });
  if (!bvid && aid) { q.delete('bvid'); q.set('aid', String(aid)); }
  const headers = { Referer: COM_REFERER };
  if (sessdata) headers.Cookie = `SESSDATA=${sessdata}`;
  const { json } = await fetchJson(`${COM_API}/x/player/playurl?${q.toString()}`, { headers, sessdata });
  if (!json || typeof json.code !== 'number') {
    throw new ApiError(502, 'bad_response', 'Bilibili gave an unreadable answer. Try again in a minute.');
  }
  if (json.code !== 0) {
    const msg = String(json.message || '');
    if (json.code === -10403) throw loginError();
    if (/地区|版权|region/i.test(msg)) throw regionError(json.code);
    throw new ApiError(502, 'bilibili_error', `Bilibili error ${json.code}: ${msg || 'unknown error'}`);
  }
  const dash = json.data && json.data.dash;
  const durl = json.data && json.data.durl;
  if (dash && dash.video && dash.video.length) {
    const videos = dash.video.map((v, i) => ({
      id: i,
      qn: v.id,
      label: COM_QN_LABELS[v.id] || `${v.width}x${v.height}`,
      width: v.width || null,
      height: v.height || null,
      bandwidth: v.bandwidth || null,
      // .com DASH gives bandwidth, not size — estimate from duration
      size: duration && v.bandwidth ? Math.round((v.bandwidth * duration) / 8) : null,
      size_estimated: true,
      codecs: v.codecs || null,
      url: v.baseUrl || v.base_url,
    })).sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
    const audio = (dash.audio || []).map((a, i) => ({
      id: i,
      label: a.bandwidth ? `Audio ${Math.round(a.bandwidth / 1000)} kbps` : 'Audio',
      bandwidth: a.bandwidth || null,
      size: duration && a.bandwidth ? Math.round((a.bandwidth * duration) / 8) : null,
      size_estimated: true,
      codecs: a.codecs || null,
      url: a.baseUrl || a.base_url,
    })).sort((a, b) => (b.bandwidth || 0) - (a.bandwidth || 0));
    return { formats: videos, audio, bvid, aid: aid ? String(aid) : null, cid: String(viewCid) };
  }
  if (durl && durl.length) {
    // single progressive MP4 (low qualities only) — no merge needed
    const d = durl[0];
    return {
      formats: [{
        id: 0, label: 'MP4 (single file)', width: null, height: null,
        bandwidth: null, size: d.size || null, codecs: null,
        url: d.url, direct: true,
      }],
      audio: [],
      bvid, aid: aid ? String(aid) : null, cid: String(viewCid),
    };
  }
  throw new ApiError(502, 'no_formats', 'Bilibili returned no video streams for this video.');
}

function pickQuality(formats, quality) {
  if (!quality) return formats[0];
  const q = String(quality).trim().toLowerCase();
  // exact label match
  let hit = formats.find((f) => String(f.label || '').toLowerCase() === q);
  if (hit) return hit;
  // "1080p" / "720p60" style
  const hp = /^(\d{3,4})p/.exec(q);
  if (hp) {
    const h = parseInt(hp[1], 10);
    hit = formats.find((f) => f.height === h);
    if (hit) return hit;
  }
  // "1920x1080" style
  const wh = /^(\d+)x(\d+)$/.exec(q);
  if (wh) {
    hit = formats.find((f) => f.width === parseInt(wh[1], 10) && f.height === parseInt(wh[2], 10));
    if (hit) return hit;
  }
  // qn number (.com)
  if (/^\d+$/.test(q)) {
    hit = formats.find((f) => String(f.qn) === q);
    if (hit) return hit;
    const idx = parseInt(q, 10);
    if (formats[idx]) return formats[idx];
  }
  // label contains, e.g. "1080"
  hit = formats.find((f) => String(f.label || '').toLowerCase().includes(q));
  if (hit) return hit;
  return formats[0];
}

// ---------------------------------------------------------------------------
// express app
// ---------------------------------------------------------------------------
const app = express();
app.disable('x-powered-by');
app.use(express.json({ limit: '10kb' }));

// CORS — open by design: this is one person's own service, the phone app
// (a different origin) must be able to call it. See README.
app.use((req, res, next) => {
  res.set('Access-Control-Allow-Origin', '*');
  res.set('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.set('Access-Control-Allow-Headers', 'Content-Type, x-sessdata, x-worker-key');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

// optional shared secret: set WORKER_KEY in Render env to lock the worker
// to the app. When unset, the worker is open (personal use).
app.use((req, res, next) => {
  if (req.path === '/health') return next();
  if (WORKER_KEY && req.get('x-worker-key') !== WORKER_KEY) {
    return res.status(401).json({ error: { code: 'unauthorized', message: 'Missing or wrong worker key.' } });
  }
  next();
});

app.get('/health', (req, res) => res.json({ ok: true }));

app.get('/usage', (req, res) => {
  res.json({
    ...usage,
    resets_on_restart: true,
    note: 'Counters live only in memory and reset whenever the service restarts or sleeps (Render free tier sleeps after 15 min idle). They are approximate — use them as a rough guide against the ~5 GB/month free bandwidth, not as an exact bill.',
    free_bandwidth_bytes_per_month: 5 * 1024 * 1024 * 1024,
  });
});

app.post('/resolve', async (req, res, next) => {
  try {
    usage.resolves += 1;
    const norm = normalizeInput(req.body && req.body.url);
    let parsed;
    let finalUrl = null;
    if (norm.bare) {
      parsed = norm.parsed;
    } else {
      const r = await resolveRedirects(norm.url);
      finalUrl = r.url;
      parsed = parseBilibiliUrl(finalUrl);
    }
    const meta = await resolveMetadata(parsed, finalUrl || (parsed.type === 'tv'
      ? `https://www.bilibili.tv/en/video/${parsed.aid || ''}`
      : `https://www.bilibili.com/video/${parsed.bvid || ('av' + parsed.aid)}`));
    log('resolve', meta.type, meta.aid || meta.ep_id || meta.bvid || '');
    res.json(meta);
  } catch (err) { next(err); }
});

app.get('/formats', async (req, res, next) => {
  try {
    usage.formatsCalls += 1;
    const sessdata = getSessdata(req);
    const type = (req.query.type || 'tv').toString().toLowerCase() === 'com' ? 'com' : 'tv';
    const { aid, ep_id, bvid, cid } = req.query;
    if (type === 'tv' && !aid && !ep_id) {
      throw new ApiError(400, 'missing_id', 'Give aid= or ep_id= for a bilibili.tv video.');
    }
    if (type === 'com' && !bvid && !aid && !ep_id) {
      throw new ApiError(400, 'missing_id', 'Give bvid=, aid= or ep_id= for a bilibili.com video.');
    }
    let out;
    if (type === 'tv') {
      out = await getTvFormats({ aid: aid ? String(aid) : null, ep_id: ep_id ? String(ep_id) : null, sessdata });
      log('formats tv', aid || ep_id, 'login:', sessdata ? 'yes' : 'no');
      res.json({
        type: 'tv', aid: aid ? String(aid) : null, ep_id: ep_id ? String(ep_id) : null,
        login: !!sessdata, formats: stripUrls(out.formats), audio: stripUrls(out.audio),
      });
    } else {
      // .com bangumi episode id -> resolve to bvid/cid first
      let useBvid = bvid ? String(bvid) : null;
      let useAid = aid ? String(aid) : null;
      let useCid = cid ? String(cid) : null;
      if (ep_id) {
        const season = await fetchPgcSeason({ ep_id: String(ep_id) });
        const ep = season && season.episodes.find((e) => e.ep_id === String(ep_id));
        if (!ep || !ep.cid) throw new ApiError(404, 'episode_not_found', 'That episode was not found on Bilibili.');
        useBvid = ep.bvid; useCid = ep.cid;
      }
      out = await getComFormats({ bvid: useBvid, aid: useAid, cid: useCid, sessdata });
      log('formats com', useBvid || useAid || ep_id, 'login:', sessdata ? 'yes' : 'no');
      res.json({
        type: 'com', bvid: out.bvid, aid: out.aid, cid: out.cid,
        login: !!sessdata, formats: stripUrls(out.formats), audio: stripUrls(out.audio),
      });
    }
  } catch (err) { next(err); }
});

app.get('/download', async (req, res, next) => {
  const sessdata = getSessdata(req);
  let ff = null;
  let bytesSent = 0;
  let finished = false;
  let timer = null;
  const cleanup = () => {
    if (timer) { clearTimeout(timer); timer = null; }
    if (ff && !ff.killed) { try { ff.kill('SIGKILL'); } catch (_) {} ff = null; }
  };
  req.on('close', () => { if (!finished) cleanup(); });

  try {
    const type = (req.query.type || 'tv').toString().toLowerCase() === 'com' ? 'com' : 'tv';
    const { aid, ep_id, bvid, cid, quality } = req.query;
    if (type === 'tv' && !aid && !ep_id) {
      throw new ApiError(400, 'missing_id', 'Give aid= or ep_id= for a bilibili.tv video.');
    }
    if (type === 'com' && !bvid && !aid && !ep_id) {
      throw new ApiError(400, 'missing_id', 'Give bvid=, aid= or ep_id= for a bilibili.com video.');
    }

    let formatsOut;
    let title = 'bilibili-video';
    if (type === 'tv') {
      formatsOut = await getTvFormats({ aid: aid ? String(aid) : null, ep_id: ep_id ? String(ep_id) : null, sessdata });
      const seasonId = req.query.season_id ? String(req.query.season_id) : null;
      const titleUrl = aid
        ? `https://www.bilibili.tv/en/video/${aid}`
        : (seasonId && ep_id ? `https://www.bilibili.tv/en/play/${seasonId}/${ep_id}` : null);
      const meta = titleUrl ? await resolveMetadata(
        { type: 'tv', aid: aid ? String(aid) : null, ep_id: ep_id ? String(ep_id) : null, season_id: seasonId },
        titleUrl,
      ).catch(() => null) : null;
      if (meta && meta.title) title = meta.title;
    } else {
      let useBvid = bvid ? String(bvid) : null;
      let useAid = aid ? String(aid) : null;
      let useCid = cid ? String(cid) : null;
      if (ep_id) {
        const season = await fetchPgcSeason({ ep_id: String(ep_id) });
        const ep = season && season.episodes.find((e) => e.ep_id === String(ep_id));
        if (!ep || !ep.cid) throw new ApiError(404, 'episode_not_found', 'That episode was not found on Bilibili.');
        useBvid = ep.bvid; useCid = ep.cid;
        if (season.title) title = season.title;
      }
      formatsOut = await getComFormats({ bvid: useBvid, aid: useAid, cid: useCid, sessdata });
      if (!title || title === 'bilibili-video') {
        const view = await fetchComView({ bvid: useBvid, aid: useAid }).catch(() => null);
        if (view && view.title) title = view.title;
      }
    }

    const video = pickQuality(formatsOut.formats, quality);
    if (!video || !video.url) throw new ApiError(502, 'no_formats', 'No playable stream was found for this quality.');
    const audio = (formatsOut.audio || [])[0] || null;
    const referer = type === 'tv' ? TV_REFERER : COM_REFERER;

    log('download', type, aid || ep_id || bvid || '', 'quality:', video.label, 'audio:', audio ? 'yes' : 'no');
    usage.downloadsStarted += 1;

    res.set({
      'Content-Type': 'video/mp4',
      'Content-Disposition': contentDisposition(title),
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff',
    });

    // Overall cap: kill a stalled/hung download after 30 minutes.
    timer = setTimeout(() => {
      log('download timeout — killing ffmpeg');
      cleanup();
      if (!res.writableEnded) { try { res.destroy(); } catch (_) {} }
    }, DOWNLOAD_TIMEOUT_MS);

    if (video.direct || !audio) {
      // Single progressive file (or video-only): proxy-stream it directly.
      const controller = new AbortController();
      req.on('close', () => { if (!finished) controller.abort(); });
      const upstream = await fetch(video.url, {
        headers: { 'User-Agent': UA, Referer: referer },
        signal: controller.signal,
      });
      if (!upstream.ok || !upstream.body) {
        throw new ApiError(502, 'upstream_failed', `Bilibili's file server answered ${upstream.status}. Try again.`);
      }
      const reader = upstream.body.getReader();
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          bytesSent += value.length;
          usage.bytesServed += value.length;
          if (!res.write(value)) await new Promise((r) => res.once('drain', r));
        }
      } finally {
        try { reader.releaseLock(); } catch (_) {}
      }
      finished = true;
      usage.downloadsFinished += 1;
      cleanup();
      res.end();
      return;
    }

    // Normal case: merge separate video+audio with ffmpeg, stream-copy,
    // fragmented MP4 straight to the response. Nothing touches disk.
    const headersArg = `Referer: ${referer}\r\nUser-Agent: ${UA}\r\n`;
    ff = spawn('ffmpeg', [
      '-hide_banner', '-loglevel', 'error',
      '-headers', headersArg,
      '-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_delay_max', '5',
      '-i', video.url,
      '-headers', headersArg,
      '-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_delay_max', '5',
      '-i', audio.url,
      '-map', '0:v:0', '-map', '1:a:0',
      '-c', 'copy',
      '-movflags', 'frag_keyframe+empty_moov',
      '-f', 'mp4', 'pipe:1',
    ], { stdio: ['ignore', 'pipe', 'pipe'] });

    let stderr = '';
    ff.stderr.on('data', (d) => { stderr += d.toString(); if (stderr.length > 8192) stderr = stderr.slice(-8192); });

    ff.stdout.on('data', (chunk) => {
      bytesSent += chunk.length;
      usage.bytesServed += chunk.length;
    });
    ff.stdout.on('error', () => cleanup());
    ff.on('error', (err) => {
      if (finished) return;
      finished = true;
      cleanup();
      log('ffmpeg spawn failed:', err.message);
      if (!res.headersSent) {
        res.status(500).json({ error: { code: 'ffmpeg_failed', message: 'The video converter (ffmpeg) is not available on this server.' } });
      } else {
        try { res.destroy(); } catch (_) {}
      }
    });
    ff.on('close', (code) => {
      if (finished) return;
      finished = true;
      cleanup();
      if (code === 0) {
        usage.downloadsFinished += 1;
        if (!res.writableEnded) res.end();
      } else {
        log('ffmpeg exited', code, 'bytes sent:', bytesSent, 'stderr:', scrub(stderr, sessdata).slice(0, 300));
        if (!res.headersSent) {
          res.status(502).json({ error: { code: 'convert_failed', message: 'The video could not be merged. Bilibili may have blocked this server — try again in a few minutes.' } });
        } else {
          try { res.destroy(); } catch (_) {}
        }
      }
    });

    ff.stdout.pipe(res);
  } catch (err) {
    finished = true;
    cleanup();
    next(err);
  }
});

// ---------------------------------------------------------------------------
// error handler — SESSDATA is scrubbed out of everything, always.
// ---------------------------------------------------------------------------
app.use((err, req, res, _next) => {
  const sessdata = getSessdata(req);
  if (err instanceof ApiError) {
    log('error', err.code, err.status);
    return res.status(err.status).json({ error: { code: err.code, message: scrub(err.message, sessdata) } });
  }
  log('error unexpected:', scrub(err && err.message, sessdata));
  res.status(500).json({ error: { code: 'internal', message: 'Something went wrong on the worker. Try again.' } });
});

const server = app.listen(PORT, () => {
  log(`bilibili-worker listening on port ${PORT} (WORKER_KEY ${WORKER_KEY ? 'set' : 'not set'})`);
});
// Long downloads stream for many minutes — do not let Node's default
// 5-minute request timeout kill them. The /download handler has its own
// 30-minute cap.
server.requestTimeout = DOWNLOAD_TIMEOUT_MS;
server.headersTimeout = 60 * 1000;
server.keepAliveTimeout = 65 * 1000;
