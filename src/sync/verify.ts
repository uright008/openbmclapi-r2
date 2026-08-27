import { createHash } from 'node:crypto';
import { ControlClient } from '../control/http.js';
import { MIB, type Config } from '../config.js';
import { humanBytes, logger } from '../log.js';
import { MEASURE_PATTERN, measureExpectedLength } from '../r2/measure.js';
import type { FileEntry } from '../types.js';
import { hashAlgOf } from '../util.js';

const log = logger('verify');

export interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

/**
 * 端到端自检：只通过「源站 URL」取字节（也就是启动器实际会打的地址），
 * 因此它同时证明了：
 *   1) R2 custom domain 能按请求路径命中对象；
 *   2) 查询串完全无关（同一对象，带 / 不带签名参数都能取到）；
 *   3) measure 的正文长度与 pattern 精确一致。
 * 本进程不参与任何一次响应。
 */
export async function verifyOrigin(cfg: Config, sample = 10, seed = 1): Promise<CheckResult[]> {
  const results: CheckResult[] = [];
  const control = new ControlClient(cfg);
  const files = await control.files();

  const picked = pickRandom(files, sample, seed);
  for (const f of picked) {
    const clean = await get(`${cfg.originBase}/download/${f.hash}`);
    results.push(await checkBytes('download 无查询串', f, clean));
    const signed = await get(`${cfg.originBase}/download/${f.hash}?name=x.json&s=AAAA&e=zzzz`);
    results.push(await checkBytes('download 带无关查询串', f, signed));
  }

  for (const size of [0, 1, 7, cfg.measureMax]) {
    const url = `${cfg.originBase}/measure/${size}`;
    const res = await get(url);
    if (!res.ok) {
      results.push({ name: `measure/${size}`, ok: false, detail: `HTTP ${res.status}` });
      continue;
    }
    const expected = measureExpectedLength(size);
    const okLen = res.bytes.length === expected;
    let okPattern = true;
    for (let i = 0; i < Math.min(res.bytes.length, 4096); i++) {
      if (res.bytes[i] !== MEASURE_PATTERN[i % MEASURE_PATTERN.length]) {
        okPattern = false;
        break;
      }
    }
    results.push({
      name: `measure/${size}`,
      ok: okLen && okPattern,
      detail: `${humanBytes(res.bytes.length)} (期望 ${humanBytes(expected)}) pattern=${okPattern} ct=${res.contentType}`,
    });
  }

  // Range 支持（启动器并发分块下载依赖它）
  if (picked[0]) {
    const f = picked.find((x) => x.size > 4 * MIB) ?? picked[0];
    const res = await fetch(`${cfg.originBase}/download/${f.hash}`, {
      headers: { range: 'bytes=100-1099' },
      signal: AbortSignal.timeout(60_000),
    });
    const bytes = Buffer.from(await res.arrayBuffer());
    results.push({
      name: 'range 请求',
      ok: res.status === 206 && bytes.length === 1000,
      detail: `HTTP ${res.status} len=${bytes.length} content-range=${res.headers.get('content-range')}`,
    });
  }

  for (const r of results) {
    process.stdout.write(`${r.ok ? '  OK  ' : ' FAIL '} ${r.name.padEnd(24)} ${r.detail}\n`);
  }
  const failed = results.filter((r) => !r.ok).length;
  log.info(`verify: ${results.length - failed}/${results.length} 通过`);
  return results;
}

async function checkBytes(name: string, f: FileEntry, res: { ok: boolean; status: number; bytes: Buffer }): Promise<CheckResult> {
  if (!res.ok) return { name: `${name} ${f.path}`, ok: false, detail: `HTTP ${res.status}` };
  const alg = hashAlgOf(f.hash);
  const actual = createHash(alg).update(res.bytes as Uint8Array).digest('hex');
  return {
    name: `${name} ${f.path.slice(0, 40)}`,
    ok: actual === f.hash.toLowerCase() && res.bytes.length === f.size,
    detail: `${humanBytes(res.bytes.length)} ${alg}=${actual === f.hash.toLowerCase()}`,
  };
}

async function get(url: string): Promise<{ ok: boolean; status: number; bytes: Buffer; contentType?: string }> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(120_000) });
    const bytes = Buffer.from(await res.arrayBuffer());
    return { ok: res.ok, status: res.status, bytes, contentType: res.headers.get('content-type') ?? undefined };
  } catch (e) {
    return { ok: false, status: 0, bytes: Buffer.alloc(0), contentType: (e as Error).message };
  }
}

function pickRandom<T>(arr: T[], n: number, seed: number): T[] {
  if (arr.length <= n) return arr;
  const out: T[] = [];
  let s = seed >>> 0;
  const rnd = () => {
    s = (s * 1664525 + 1013904223) >>> 0;
    return s / 2 ** 32;
  };
  const used = new Set<number>();
  while (out.length < n && used.size < arr.length) {
    const i = Math.floor(rnd() * arr.length);
    if (used.has(i)) continue;
    used.add(i);
    out.push(arr[i]!);
  }
  return out;
}
