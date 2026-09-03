import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { ControlClient } from '../control/http.js';
import { ControlDownloader, type StreamResult } from '../control/download.js';
import { MIB, type Config } from '../config.js';
import { humanBytes, logger } from '../log.js';
import { basenameOf, downloadKey } from '../r2/keys.js';
import { contentTypeFor, dispositionFor } from '../r2/mime.js';
import { R2Store } from '../r2/store.js';
import type { FileEntry } from '../types.js';
import { mapWithConcurrency, msg, retry } from '../util.js';

const log = logger('sync');

/** 同一个 hash 可能被多个规范路径引用（清单是 path->hash）。数据面按 hash 寻址，故合并成一个上传单元。 */
export interface SyncUnit {
  hash: string;
  size: number;
  /** 用于 Content-Disposition / metadata 的代表路径 */
  path: string;
  refs: number;
}

export interface SyncStats {
  units: number;
  missing: number;
  uploaded: number;
  uploadedBytes: number;
  failed: { hash: string; path: string; error: string }[];
  gcDeleted: number;
  seconds: number;
}

export function groupByHash(files: FileEntry[]): Map<string, SyncUnit> {
  const units = new Map<string, SyncUnit>();
  for (const f of files) {
    const hash = f.hash.toLowerCase();
    const cur = units.get(hash);
    if (!cur) {
      units.set(hash, { hash, size: f.size, path: f.path, refs: 1 });
    } else {
      cur.refs++;
      // 挑一个“更像真名”的路径：优先更短的（原版 basename(path) 语义下等价）
      if (f.path.length < cur.path.length) cur.path = f.path;
      cur.size = Math.max(cur.size, f.size);
    }
  }
  return units;
}

/** download key 的 hash 首字符必然是 hex（keys.ts 强制），按它切段并行列举 */
const HASH_FIRST_CHARS = '0123456789abcdef'.split('');

/**
 * 列出桶内已有 download/<hash>，返回 hash -> size。
 *
 * 并行化：ListObjectsV2 的 MaxKeys 上限固定 1000，同一前缀只能靠
 * ContinuationToken 串行翻页——21 万对象 ≈ 210 页 = 210 个串行 RTT。
 * download key 的 hash 首字符是 0-9a-f 之一且近似均匀，因此按首字符切成
 * 16 段，每段独立翻页、段间并发（jobs 个 worker），总延迟降到约
 * ceil(210/16) ≈ 13 个 RTT。请求总数不变（仍约 ceil(N/1000)，小桶至多多
 * 16 次空页请求，可忽略）。
 */
export async function scanBucket(
  store: Pick<R2Store, 'list' | 'rel'>,
  jobs = HASH_FIRST_CHARS.length,
): Promise<Map<string, number>> {
  const segs = new Array<Map<string, number>>(HASH_FIRST_CHARS.length);
  await mapWithConcurrency(HASH_FIRST_CHARS, jobs, async (c, i) => {
    const seg = new Map<string, number>();
    for await (const o of store.list(`download/${c}`)) {
      if (!o.Key) continue;
      const hash = store.rel(o.Key).slice('download/'.length);
      if (hash) seg.set(hash, Number(o.Size ?? 0));
    }
    segs[i] = seg;
  });
  const out = new Map<string, number>();
  for (const seg of segs) for (const [hash, size] of seg) out.set(hash, size);
  return out;
}

export interface PlanResult {
  units: SyncUnit[];
  missing: SyncUnit[];
  /** 桶内现有 download 对象（hash -> size）；GC/printStatus 直接复用，避免二次 list */
  existing: Map<string, number>;
  bucketObjects: number;
  bucketBytes: number;
}

export async function plan(
  cfg: Config,
  store: R2Store,
  control: ControlClient,
): Promise<PlanResult> {
  const files = await control.files();
  persistManifest(cfg, files);
  const units = [...groupByHash(files).values()];
  const existing = await scanBucket(store);
  const missing = units.filter((u) => existing.get(u.hash) !== u.size);
  let bucketBytes = 0;
  for (const size of existing.values()) {
    bucketBytes += size;
  }
  return { units, missing, existing, bucketObjects: existing.size, bucketBytes };
}

export async function runSync(cfg: Config, opts: { gc?: boolean; limit?: number } = {}): Promise<SyncStats> {
  const started = Date.now();
  const store = new R2Store();
  const control = new ControlClient(cfg);
  const dl = new ControlDownloader(cfg, () => control.token);

  const conf = await control.configuration().catch((e) => {
    log.warn('拿不到 configuration，使用默认并发:', msg(e));
    return { sync: { source: 'unknown', concurrency: 4 } };
  });
  const concurrency = cfg.syncConcurrency ?? Math.max(1, conf.sync.concurrency || 4);
  log.info(`主控同步策略: source=${conf.sync.source} concurrency=${conf.sync.concurrency} -> 实际 ${concurrency}`);

  const planRes = await plan(cfg, store, control);
  let missing = planRes.missing;
  if (opts.limit && opts.limit > 0) missing = missing.slice(0, opts.limit);
  log.info(
    `清单 ${planRes.units.length} 个唯一 hash（桶内 ${planRes.bucketObjects} 个对象 / ${humanBytes(planRes.bucketBytes)}）` +
      `，缺失 ${missing.length} 个 / ${humanBytes(missing.reduce((a, u) => a + u.size, 0))}`,
  );

  const stats: SyncStats = {
    units: planRes.units.length,
    missing: missing.length,
    uploaded: 0,
    uploadedBytes: 0,
    failed: [],
    gcDeleted: 0,
    seconds: 0,
  };

  if (missing.length === 0) {
    stats.seconds = (Date.now() - started) / 1000;
  } else {
    const progress = makeProgress(stats, missing);
    await mapWithConcurrency(missing, concurrency, async (unit) => {
      try {
        const bytes = await syncOne(cfg, store, dl, unit);
        stats.uploaded++;
        stats.uploadedBytes += bytes;
      } catch (e) {
        stats.failed.push({ hash: unit.hash, path: unit.path, error: msg(e) });
        log.error(`同步失败 ${unit.path} (${unit.hash}): ${msg(e)}`);
      } finally {
        progress.tick(unit.size);
      }
    });
    progress.done();
  }

  if (opts.gc ?? true) {
    const keep = new Set(planRes.units.map((u) => u.hash));
    // 直接复用 plan 已列举的桶内容，不再第二次全量 list
    const doomed: string[] = [];
    for (const hash of planRes.existing.keys()) if (!keep.has(hash)) doomed.push(`download/${hash}`);
    if (doomed.length) {
      stats.gcDeleted = await store.deleteMany(doomed);
      log.info(`GC: 删除 ${stats.gcDeleted} 个清单外对象（只扫 download/ 前缀，绝不动 measure/）`);
    } else {
      log.info('GC: 无过期文件');
    }
  }

  stats.seconds = (Date.now() - started) / 1000;
  log.info(
    `同步结束: 上传 ${stats.uploaded}/${stats.missing}（${humanBytes(stats.uploadedBytes)}），` +
      `失败 ${stats.failed.length}，耗时 ${stats.seconds.toFixed(0)}s`,
  );
  if (stats.failed.length) {
    writeFailures(cfg, stats.failed);
    log.warn(`失败清单已写入 ${failuresPath(cfg)}`);
  }
  if (stats.failed.length > 0 && stats.uploaded === 0) throw new Error('全部同步失败');
  return stats;
}

/** 单个文件：主控路径 -> （必要时）按 hash 回填 -> 边流边校验 -> multipart 落 R2 */
async function syncOne(cfg: Config, store: R2Store, dl: ControlDownloader, unit: SyncUnit): Promise<number> {
  const rel = `download/${unit.hash}`;
  let lastErr: unknown;
  const redirectChains: string[][] = [];

  for (let strategy = 0; strategy < 2; strategy++) {
    try {
      return await retry(
        async () => {
          const res: StreamResult =
            strategy === 0 ? await dl.openByPath(unit.path) : await dl.openByHash(unit.hash);
          redirectChains.push(res.redirectUrls);
          try {
            await store.putStream(rel, res.body, {
              expectedHash: unit.hash,
              contentType: contentTypeFor(unit.path),
              contentDisposition: dispositionFor(basenameOf(unit.path)),
              cacheControl: cfg.downloadCacheControl,
              partSize: 5 * MIB,
              metadata: { 'bmclapi-path': unit.path, 'bmclapi-size': String(unit.size), 'bmclapi-refs': String(unit.refs) },
            });
          } finally {
            // 流可能已因网络断损坏（底层 undici 报错后 destroy 可能再抛一次），
            // 这里必须容错，否则会掩盖真正的失败原因
            try {
              res.body.destroy();
            } catch {
              /* 已损坏的流，忽略 */
            }
          }
          const head = await store.head(rel);
          if (!head) throw new Error('写入后回读不到对象');
          if (head.size !== unit.size) {
            throw new Error(`尺寸不符: 桶内 ${head.size} 清单 ${unit.size}`);
          }
          return head.size;
        },
        {
          retries: cfg.syncRetries,
          label: rel,
          shouldRetry: (e) => !isPermanent(e),
        },
      );
    } catch (e) {
      lastErr = e;
      log.debug(`strategy=${strategy} 对 ${unit.path} 失败: ${msg(e)}`);
    }
  }

  // 上游 cluster.ts:242-251：把重定向链上报主控
  const chain = redirectChains.at(-1) ?? [unit.path];
  await dl.report([new URL(unit.path, cfg.control).toString(), ...chain.slice(1)], lastErr);
  throw lastErr instanceof Error ? lastErr : new Error(String(lastErr));
}

function isPermanent(e: unknown): boolean {
  const status = (e as { status?: number })?.status;
  return status === 404 || status === 403 || status === 400;
}

function makeProgress(stats: SyncStats, missing: SyncUnit[]) {
  const total = missing.reduce((a, u) => a + u.size, 0);
  const t0 = Date.now();
  const isTTY = process.stdout.isTTY === true;
  let done = 0;
  let lastLog = 0;
  return {
    tick(size: number) {
      done += size;
      const now = Date.now();
      if (now - lastLog < 5000) return;
      lastLog = now;
      const secs = (now - t0) / 1000;
      const rate = secs > 0 ? done / secs : 0;
      const line =
        `进度 ${stats.uploaded + stats.failed.length}/${missing.length} ` +
        `${humanBytes(done)}/${humanBytes(total)} ` +
        `${(rate / MIB).toFixed(1)} MiB/s 失败 ${stats.failed.length}`;
      if (isTTY) process.stdout.write('\r' + line.padEnd(96));
      else log.info(line);
    },
    done() {
      if (isTTY) process.stdout.write('\n');
    },
  };
}

function manifestPath(cfg: Config): string {
  return join(cfg.stateDir, 'manifest.json');
}

function failuresPath(cfg: Config): string {
  return join(cfg.stateDir, 'failures.json');
}

function persistManifest(cfg: Config, files: FileEntry[]): void {
  mkdirSync(cfg.stateDir, { recursive: true });
  writeFileSync(
    manifestPath(cfg),
    JSON.stringify({ at: new Date().toISOString(), count: files.length, files }),
    'utf8',
  );
}

function writeFailures(cfg: Config, failures: SyncStats['failed']): void {
  mkdirSync(cfg.stateDir, { recursive: true });
  writeFileSync(failuresPath(cfg), JSON.stringify({ at: new Date().toISOString(), failures }, null, 2), 'utf8');
}

export function loadManifest(cfg: Config): FileEntry[] | undefined {
  try {
    const raw = JSON.parse(readFileSync(manifestPath(cfg), 'utf8')) as { files: FileEntry[] };
    return raw.files;
  } catch {
    return undefined;
  }
}

export async function printStatus(cfg: Config): Promise<void> {
  const store = new R2Store();
  const control = new ControlClient(cfg);
  const planned = await plan(cfg, store, control);
  let measure = 0;
  let measureBytes = 0;
  for await (const o of store.list('measure/')) {
    measure++;
    measureBytes += Number(o.Size ?? 0);
  }
  const downloadBytes = planned.bucketBytes;
  process.stdout.write(
    [
      `清单唯一 hash     ${planned.units.length}`,
      `缺失             ${planned.missing.length}` +
        ` (${humanBytes(planned.missing.reduce((a, u) => a + u.size, 0))})`,
      `桶内 download/   ${planned.bucketObjects} 个 / ${humanBytes(downloadBytes)}`,
      `桶内 measure/    ${measure} 个 / ${humanBytes(measureBytes)}`,
      `本进程服务字节    0（数据面在 ${cfg.originBase}）`,
      '',
    ].join('\n'),
  );
}

/** 让 Readable 类型在这里被使用，避免 tree-shaking 误删 import */
export type { Readable };
