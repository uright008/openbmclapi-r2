import { createHash } from 'node:crypto';
import { ControlClient } from '../control/http.js';
import { MIB, type Config } from '../config.js';
import { humanBytes, logger } from '../log.js';
import { MEASURE_PATTERN, measureExpectedLength } from '../r2/measure.js';
import { R2Store } from '../r2/store.js';
import { scanBucket } from './sync.js';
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
 *
 * 取样域只限「桶里已有」的对象：同步是长跑任务，随机抽全清单必然命中
 * 还没灌进去的文件，那不是故障。用 --all 才允许把缺失算成 FAIL。
 */
export async function verifyOrigin(
  cfg: Config,
  sample = 10,
  seed = 1,
  opts: { all?: boolean } = {},
): Promise<CheckResult[]> {
  const results: CheckResult[] = [];
  const control = new ControlClient(cfg);
  const files = await control.files();
  const existing = opts.all ? null : await scanBucket(new R2Store());
  const pool = existing ? files.filter((f) => existing.has(f.hash.toLowerCase())) : files;
  if (!pool.length) {
    return [{ name: '取样', ok: false, detail: '桶里还没有任何清单内的文件，先跑 sync' }];
  }
  log.info(`从 ${pool.length}/${files.length} 个已同步文件中抽 ${sample} 个`);

  const picked = pickRandom(pool, sample, seed);
  for (const f of picked) {
    const clean = await get(`${cfg.originBase}/download/${f.hash}`);
    results.push(await checkBytes('download 无查询串', f, clean));
    const signed = await get(`${cfg.originBase}/download/${f.hash}?name=x.json&s=AAAA&e=zzzz`);
    results.push(await checkBytes('download 带无关查询串', f, signed));
  }

  for (const size of [0, 1, 7, cfg.measureMax]) {
    results.push(await checkMeasure(cfg, size));
  }

  const big = picked.find((x) => x.size > 4 * MIB) ?? picked[0]!;
  const range = await fetch(`${cfg.originBase}/download/${big.hash}`, {
    headers: { range: 'bytes=100-1099' },
    signal: AbortSignal.timeout(120_000),
  }).catch((e) => {
    results.push({ name: 'range 请求', ok: false, detail: msg(e) });
    return undefined;
  });
  if (range) {
    const bytes = Buffer.from(await range.arrayBuffer());
    results.push({
      name: 'range 请求',
      ok: range.status === 206 && bytes.length === 1000,
      detail: `HTTP ${range.status} len=${bytes.length} content-range=${range.headers.get('content-range')}`,
    });
  }

  for (const r of results) {
    process.stdout.write(`${r.ok ? '  OK  ' : ' FAIL '} ${r.name.padEnd(26)} ${r.detail}\n`);
  }
  const failed = results.filter((r) => !r.ok).length;
  log.info(`verify: ${results.length - failed}/${results.length} 通过`);
  return results;
}

/** measure 大尺寸只验头尾 + 声明长度：整取 200MiB 只是把同一条链路再堵一遍 */
async function checkMeasure(cfg: Config, size: number): Promise<CheckResult> {
  const name = `measure/${size}`;
  const url = `${cfg.originBase}/measure/${size}`;
  const expected = measureExpectedLength(size);
  if (size <= 8) {
    const res = await get(url);
    if (!res.ok) return { name, ok: false, detail: `HTTP ${res.status} ${res.contentType ?? ''}`.trim() };
    const okLen = res.bytes.length === expected;
    return {
      name,
      ok: okLen && assertHead(res.bytes),
      detail: `${humanBytes(res.bytes.length)} (期望 ${humanBytes(expected)}) pattern=${assertHead(res.bytes)}`,
    };
  }
  const head = await fetch(url, { headers: { range: 'bytes=0-4095' }, signal: AbortSignal.timeout(120_000) }).catch(
    (e) => void msg(e),
  );
  if (!head || !head.ok) return { name, ok: false, detail: `HTTP ${head?.status ?? 0}` };
  const headBytes = Buffer.from(await head.arrayBuffer());
  const tail = await fetch(url, {
    headers: { range: `bytes=${expected - 4096}-${expected - 1}` },
    signal: AbortSignal.timeout(120_000),
  }).catch(() => undefined);
  const tailBytes = tail?.ok ? Buffer.from(await tail.arrayBuffer()) : Buffer.alloc(0);
  // 206 的 content-length 是本段长度，对象总大小在 content-range 的 '/' 之后
  const cr = head.headers.get('content-range') ?? '';
  const declared = head.status === 206 ? Number(cr.split('/')[1]) : Number(head.headers.get('content-length'));
  const ok =
    (head.status === 206 || head.status === 200) &&
    declared > 0 &&
    declared === expected &&
    headBytes.length === 4096 &&
    tailBytes.length === 4096 &&
    assertHead(headBytes) &&
    assertPatternAt(tailBytes, (expected - 4096) % MEASURE_PATTERN.length);
  return {
    name,
    ok,
    detail: `声明 ${humanBytes(declared)} (期望 ${humanBytes(expected)}) 头尾 pattern=${assertHead(headBytes) && assertPatternAt(tailBytes, (expected - 4096) % MEASURE_PATTERN.length)}`,
  };
}

function assertHead(buf: Buffer): boolean {
  return assertPatternAt(buf, 0);
}

function assertPatternAt(buf: Buffer, offset: number): boolean {
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] !== MEASURE_PATTERN[(offset + i) % MEASURE_PATTERN.length]) return false;
  }
  return true;
}

async function checkBytes(
  name: string,
  f: FileEntry,
  res: { ok: boolean; status: number; bytes: Buffer; contentType?: string },
): Promise<CheckResult> {
  const label = `${name} ${f.path.slice(0, 44)}`;
  if (!res.ok) return { name: label, ok: false, detail: `HTTP ${res.status} ${res.contentType ?? ''}`.trim() };
  const alg = hashAlgOf(f.hash);
  const actual = createHash(alg).update(res.bytes as Uint8Array).digest('hex');
  return {
    name: label,
    ok: actual === f.hash.toLowerCase() && res.bytes.length === f.size,
    detail: `${humanBytes(res.bytes.length)} ${alg}=${actual === f.hash.toLowerCase()}`,
  };
}

function msg(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

async function get(url: string): Promise<{ ok: boolean; status: number; bytes: Buffer; contentType?: string }> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(300_000) });
    const bytes = Buffer.from(await res.arrayBuffer());
    return { ok: res.ok, status: res.status, bytes, contentType: res.headers.get('content-type') ?? undefined };
  } catch (e) {
    return { ok: false, status: 0, bytes: Buffer.alloc(0), contentType: msg(e) };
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
