#!/usr/bin/env node
/**
 * 用 wrangler 已登录的 OAuth 会话调用 Cloudflare API（只读诊断用）。
 * 绝不打印 token 本身。
 *
 *   node tools/cfapi.mjs GET /zones?name=uright.icu
 *   node tools/cfapi.mjs GET /zones/<id>/rulesets/phases/http_request_cache_settings/entrypoint
 */
import { readFileSync, existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

const CANDIDATES = [
  process.env.CF_WRANGLER_LOGIN,
  join(homedir(), '.config', 'wrangler', 'login.json'),
  join(homedir(), '.wrangler', 'config', 'default.toml'),
  join(homedir(), '.wrangler', 'login.json'),
];

function loadToken() {
  for (const p of CANDIDATES) {
    if (!p || !existsSync(p)) continue;
    const raw = readFileSync(p, 'utf8');
    if (p.endsWith('.json')) {
      const j = JSON.parse(raw);
      const tok = j?.oauth_token?.access_token ?? j?.api_token ?? j?.access_token;
      if (tok) return { token: tok, from: p, refresh: j?.oauth_token?.refresh_token };
    } else {
      const m = raw.match(/oauth_token\s*=\s*"([^"]+)"/) ?? raw.match(/api_token\s*=\s*"([^"]+)"/);
      const inner = m?.[1]?.match(/access_token\s*=\s*"([^"]+)"/)?.[1] ?? m?.[1];
      if (inner) return { token: inner, from: p };
    }
  }
  throw new Error('找不到 wrangler 登录凭证（可设置 CF_WRANGLER_LOGIN=<login.json 路径> 或 CF_API_TOKEN）');
}

const api = process.env.CF_API_TOKEN
  ? { token: process.env.CF_API_TOKEN, from: 'env CF_API_TOKEN' }
  : loadToken();

const method = process.argv[2] ?? 'GET';
const path = process.argv[3];
if (!path) {
  process.stderr.write('用法: cfapi.mjs <METHOD> <api路径> [json体]\n');
  process.exit(2);
}
const body = process.argv[4];
const res = await fetch(`https://api.cloudflare.com/client/v4${path}`, {
  method,
  headers: {
    authorization: `Bearer ${api.token}`,
    'content-type': 'application/json',
  },
  body,
});
const json = await res.json();
process.stderr.write(`# via ${api.from} -> HTTP ${res.status} success=${json.success}\n`);
const scrub = (v) => {
  if (typeof v === 'string' && v.length > 90) return v.slice(0, 60) + `…(${v.length})`;
  if (Array.isArray(v)) return v.map(scrub);
  if (v && typeof v === 'object') return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, scrub(x)]));
  return v;
};
process.stdout.write(JSON.stringify(scrub(json), null, 2) + '\n');
if (!json.success) process.exitCode = 1;
