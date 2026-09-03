import { type Config } from '../config.js';
import { humanBytes, logger } from '../log.js';
import { R2Store } from '../r2/store.js';
import { retry, msg } from '../util.js';

const log = logger('probe');

export interface ProbeResult {
  name: string;
  ok: boolean;
  detail: string;
}

/**
 * 纯 HTTP 的边缘缓存体检（不需要任何 CF API 权限）：
 *
 * 一个「Cache Everything / Edge TTL」级别的 zone 缓存规则会把 **404 也缓存**，
 * 后果是：某个 path 在我们同步到对象之前被探测过一次，该 PoP 就会长期继续回 404，
 * 即使对象已经写入。这会让主控巡检误判节点异常。
 *
 * 判据：连打两次同一个必然不存在的 path，第二次若 `cf-cache-status: HIT`，
 * 说明 miss 被缓存了 —— 必须先改 zone 缓存规则，否则不能上线。
 */
export async function probeEdgeCaching(cfg: Config): Promise<ProbeResult[]> {
  const nonce = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const paths = [`/probe/missing-${nonce}`, `/probe/missing-${nonce}.png`, `/download/${'0'.repeat(40)}${nonce.slice(-6)}`];
  const out: ProbeResult[] = [];
  for (const p of paths) {
    const first = await headOnce(cfg, p);
    const second = await headOnce(cfg, p);
    const cachingMisses = second.status === 404 && /hit/i.test(second.cacheStatus);
    out.push({
      name: `miss 是否被缓存 ${p.split('/').pop()}`,
      ok: !cachingMisses,
      detail: `#1 ${first.status}/${first.cacheStatus} #2 ${second.status}/${second.cacheStatus} cc="${second.cacheControl}"`,
    });
  }

  // 顺带确认源站确实忽略查询串（用桶里任意已存在对象；没有就先跑 measure）
  const store = new R2Store();
  const one = await store.head('measure/1');
  if (one) {
    const a = await headOnce(cfg, '/measure/1');
    const b = await headOnce(cfg, '/measure/1?name=x&s=AAA&e=zzz');
    out.push({
      name: '查询串无关（同一对象）',
      ok: a.status === 200 && b.status === 200 && a.length === b.length,
      detail: `无查询串 ${a.status}/${a.length} 带查询串 ${b.status}/${b.length}`,
    });
    const r = await fetch(`${cfg.originBase}/measure/1`, {
      headers: { range: 'bytes=0-3' },
      signal: AbortSignal.timeout(20_000),
    });
    const buf = Buffer.from(await r.arrayBuffer());
    out.push({
      name: 'range 分块可用',
      ok: r.status === 206 && buf.toString('hex') === '0066ccff',
      detail: `HTTP ${r.status} len=${buf.length} bytes=${buf.toString('hex')} content-range=${r.headers.get('content-range')}`,
    });
  } else {
    out.push({ name: '查询串无关', ok: false, detail: '桶内没有 measure/1，先跑 measure' });
  }
  for (const r of out) {
    process.stdout.write(`${r.ok ? '  OK  ' : ' FAIL '} ${r.name.padEnd(28)} ${r.detail}\n`);
  }
  return out;
}

async function headOnce(
  cfg: Config,
  path: string,
): Promise<{ status: number; cacheStatus: string; cacheControl: string; length: number }> {
  const res = await retry(
    () =>
      fetch(cfg.originBase + path, {
        method: 'GET',
        // 注意：Node fetch 的 RequestInit 没有 cache 字段；靠 URL 里的 nonce 保证必然未命中
        signal: AbortSignal.timeout(30_000),
      }),
    { retries: 2, label: `HEAD ${path}`, shouldRetry: (e) => !/abort|timeout/i.test(msg(e)) },
  );
  const length = Number(res.headers.get('content-length') ?? -1);
  await res.body?.cancel().catch(() => undefined);
  return {
    status: res.status,
    cacheStatus: res.headers.get('cf-cache-status') ?? '-',
    cacheControl: res.headers.get('cache-control') ?? '-',
    length,
  };
}

/** 上线前的硬性门禁 */
export async function preflight(cfg: Config): Promise<void> {
  const results = await probeEdgeCaching(cfg);
  const bad = results.filter((r) => !r.ok);
  if (bad.some((b) => b.name.startsWith('miss'))) {
    throw new Error(
      '源站正在缓存 404（zone 上有 Cache Everything / Edge TTL 级别的规则）。' +
        '必须先删除该缓存规则（Caching → Cache Rules / Page Rules）或改成不缓存 4xx，' +
        '否则任何一次未命中都会被钉死一年，主控巡检必然判异常。',
    );
  }
  log.info(`preflight OK（${results.length} 项）`);
}

export function summarize(results: ProbeResult[]): string {
  const ok = results.filter((r) => r.ok).length;
  return `${ok}/${results.length} 通过`;
}

export function totalBucketBytes(n: number, bytes: number): string {
  return `${n} 个对象 / ${humanBytes(bytes)}`;
}
