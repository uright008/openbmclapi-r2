#!/usr/bin/env node
/**
 * 源站缓存体检：读取 wrangler 登录后存在 ~/.config/.wrangler/login.json 的会话 token，
 * 列出决定 oba.uright.icu 缓存行为的所有 zone 侧配置。只读，不打印 token。
 *
 *   node tools/cache-audit.mjs [zone]
 */
import { readFileSync, existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { config as loadDotenv } from 'dotenv';

loadDotenv();

const HOST = process.argv[2] ?? new URL(process.env.R2_CUSTOM_HOST ?? 'https://oba.uright.icu').hostname;

function apiToken() {
  if (process.env.CF_API_TOKEN) return process.env.CF_API_TOKEN;
  const cands = [
    process.env.CF_WRANGLER_LOGIN,
    join(homedir(), '.config', '.wrangler', 'config', 'default.toml'),
    join(homedir(), '.config', '.wrangler', 'login.json'),
    join(homedir(), '.config', 'wrangler', 'login.json'),
    join(homedir(), '.wrangler', 'config', 'default.toml'),
  ].filter(Boolean);
  for (const p of cands) {
    if (!existsSync(p)) continue;
    try {
      if (p.endsWith('.json')) {
        const j = JSON.parse(readFileSync(p, 'utf8'));
        const t = j?.oauth_token?.access_token ?? j?.api_token ?? j?.access_token;
        if (t) return t;
      } else {
        const raw = readFileSync(p, 'utf8');
        // wrangler 存的是 `oauth_token = "<bearer>"`（顶层键，不是嵌套表）
        const m = raw.match(/^oauth_token\s*=\s*"([^"]+)"/m) ?? raw.match(/access_token\s*=\s*"([^"]+)"/);
        if (m?.[1]) return m[1];
      }
    } catch {
      /* 继续找下一个 */
    }
  }
  throw new Error('找不到 Cloudflare 凭证（可设 CF_API_TOKEN 或 CF_WRANGLER_LOGIN）');
}

const token = apiToken();
const call = async (path) => {
  const res = await fetch(`https://api.cloudflare.com/client/v4${path}`, {
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
  });
  const json = await res.json().catch(() => ({}));
  return { status: res.status, ok: json.success === true, result: json.result, errors: json.errors };
};

const parts = HOST.split('.');
let zone = null;
for (let i = 1; i < parts.length; i++) {
  const name = parts.slice(i).join('.');
  const r = await call(`/zones?name=${encodeURIComponent(name)}`);
  const found = Array.isArray(r.result) ? r.result[0] : undefined;
  if (found) {
    zone = found;
    console.log(`host=${HOST}  ->  zone=${found.name} (${found.id})  plan=${found.plan?.name}`);
    break;
  }
}
if (!zone) {
  console.error('找不到该 host 所属 zone，请检查 R2_CUSTOM_HOST');
  process.exit(1);
}

const show = (label, rows, fmt) => {
  console.log(`\n### ${label}`);
  if (!rows?.length) return console.log('  (无)');
  for (const r of rows) console.log(fmt(r));
};

const cache = await call(`/zones/${zone.id}/rulesets/phases/http_request_cache_settings/entrypoint`);
if (cache.ok && cache.result) {
  for (const r of cache.result.rules ?? []) {
    console.log('\n[CACHE RULE]', r.description ?? '(no desc)', '| action=', r.action);
    console.log('  when   =', r.expression);
    console.log('  extras =', JSON.stringify(r.action_parameters ?? {}));
  }
} else {
  console.log('\n[CACHE RULES] 读取失败/无:', JSON.stringify(cache.errors ?? cache.status));
}

const pages = await call(`/zones/${zone.id}/pagerules?order=status&direction=desc`);
if (pages.ok) {
  show('PAGE RULES', pages.result, (r) => `  ${r.status.padEnd(8)} targets=${JSON.stringify(r.targets)} action=${JSON.stringify(r.actions)}`);
}

const headers = await call(`/zones/${zone.id}/rulesets/phases/http_response_headers/entrypoint`);
if (headers.ok && headers.result) {
  for (const r of headers.result.rules ?? []) {
    console.log('[RESP HEADERS]', r.description ?? '', '| when=', r.expression);
    console.log('  sets =', JSON.stringify(r.action_parameters?.headers ?? r.action_parameters ?? {}));
  }
}
for (const phase of ['http_request_transform', 'http_request_sanitize', 'http_late_override']) {
  const r = await call(`/zones/${zone.id}/rulesets/phases/${phase}/entrypoint`);
  if (r.ok && Array.isArray(r.result?.rules) && r.result.rules.length) {
    for (const x of r.result.rules) console.log(`[${phase}]`, x.description ?? '', '| when=', x.expression, '|', JSON.stringify(x.action_parameters ?? {}));
  }
}
const managed = await call(`/zones/${zone.id}/rulesets/phases/http_security_headers/entrypoint`);
if (managed.ok && managed.result?.rules?.length) {
  console.log('\n[SEC HEADS]', JSON.stringify(managed.result.rules[0]?.action_parameters?.headers ?? {}, null, 0));
}

const workers = await call(`/zones/${zone.id}/filters/routes`);
if (workers.ok) {
  show(
    'WORKER ROUTES（R2 custom domain 若被 Worker 路由覆盖，源站就不是 R2 了）',
    workers.result,
    (r) => `  pattern=${r.pattern}  script=${r.script ?? '(none)'}  ${r.id}`,
  );
}

for (const key of ['cache_level', 'development_mode', 'browser_cache_ttl', 'edge_cache_ttl']) {
  const s = await call(`/zones/${zone.id}/settings/${key}`);
  console.log(`[setting] ${key} =`, s.ok ? JSON.stringify(s.result?.value ?? s.result) : `ERR ${JSON.stringify(s.errors)}`);
}

console.log('\n=== 行为探针（不依赖 API）===');
const nonce = `${Date.now()}${Math.random().toString(36).slice(2, 6)}`;
const probe = async (label, path, headers) => {
  const r = await fetch(`https://${HOST}${path}`, { redirect: 'manual', headers, signal: AbortSignal.timeout(60_000) });
  // 只看响应头：读完 body 就不能再 cancel（ReadableStream is locked）
  await r.body?.cancel().catch(() => undefined);
  console.log(
    `  ${label.padEnd(30)} HTTP ${r.status} cache-status=${r.headers.get('cf-cache-status')} ` +
      `cc="${r.headers.get('cache-control')}" age=${r.headers.get('age') ?? '-'} len=${r.headers.get('content-length')}`,
  );
};
await probe('miss 第1次', `/__probe/${nonce}`);
await probe('miss 第2次(看是否 HIT 404)', `/__probe/${nonce}`);
await probe('miss 带查询串', `/__probe/${nonce}?s=1&e=2`);
await probe('hit measure/1 无查询串', '/measure/1');
await probe('hit measure/1 带查询串', '/measure/1?s=1&e=2');
await probe('hit measure/1 第二次', '/measure/1');
await probe('点开头目录(源对象)', '/.internal/measure-source');
await probe('download 未同步 hash', `/download/${'0'.repeat(40)}`);
await probe('大对象 measure/200 第1次', '/measure/200');
await probe('大对象 measure/200 第2次', '/measure/200');
