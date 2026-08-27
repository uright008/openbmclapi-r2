import { Readable } from 'node:stream';
import { getConfig, MIB } from '../config.js';
import { logger } from '../log.js';
import { humanBytes } from '../log.js';
import { mapWithConcurrency, parseRanges, retry } from '../util.js';
import { measureKey, measureSizesUpTo } from './keys.js';
import { R2Store } from './store.js';

const log = logger('measure');

/** 与上游 measure.route.ts:15 逐字节一致：Buffer.alloc(1MiB, '0066ccff', 'hex') */
export const MEASURE_PATTERN = Buffer.from('0066ccff', 'hex');

export function measureExpectedLength(sizeMiB: number): number {
  return sizeMiB * MIB;
}

/** 生成 `length` 字节的 pattern 流，恒定内存占用 */
export function patternStream(length: number, chunkBytes = 1024 * 1024): Readable {
  if (length % MEASURE_PATTERN.length !== 0) {
    // 4 字节 pattern 必然整除任意 n*MiB；这里只是防御性检查
    throw new Error(`长度 ${length} 不是 ${MEASURE_PATTERN.length} 的整数倍，pattern 会错位`);
  }
  let written = 0;
  return new Readable({
    read() {
      if (written >= length) {
        this.push(null);
        return;
      }
      const want = Math.min(chunkBytes, length - written);
      const block = Buffer.allocUnsafe(want + (want % MEASURE_PATTERN.length));
      for (let i = 0; i < block.length; i += MEASURE_PATTERN.length) {
        MEASURE_PATTERN.copy(block, i);
      }
      const out = block.subarray(0, want);
      written += out.length;
      this.push(Buffer.from(out));
    },
  });
}

export function assertPatternBytes(buf: Buffer, offset = 0): boolean {
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] !== MEASURE_PATTERN[(offset + i) % MEASURE_PATTERN.length]) return false;
  }
  return true;
}

export interface MeasureResult {
  total: number;
  written: number;
  skipped: number;
  failed: { size: number; error: string }[];
  bytesUploaded: number;
}

/**
 * 「让 R2 穷举 measure」：把 measure/0 … measure/MEASURE_MAX 全部物化成对象。
 *
 * 为什么必须物化：纯 R2 custom domain 源站没有计算能力，
 * 而主控的带宽测量走的是 GET /measure/<size>（size<=200，正文长度必须精确）。
 * 全部 201 个对象合计 sum(0..200) MiB = 20100 MiB ≈ 19.63 GiB。
 */
export async function materializeMeasure(opts: {
  store?: R2Store;
  sizes?: number[];
  force?: boolean;
  jobs?: number;
} = {}): Promise<MeasureResult> {
  const cfg = getConfig();
  const store = opts.store ?? new R2Store();
  const sizes = opts.sizes ?? measureSizesUpTo(cfg.measureMax);
  const jobs = opts.jobs ?? cfg.measureJobs;
  const result: MeasureResult = { total: sizes.length, written: 0, skipped: 0, failed: [], bytesUploaded: 0 };

  log.info(
    `穷举 measure：${sizes.length} 个对象（${sizes[0]}…${sizes[sizes.length - 1]} MiB，` +
      `合计 ${humanBytes(measureTotalBytes(sizes))}），并发 ${jobs}`,
  );

  await mapWithConcurrency(sizes, jobs, async (size) => {
    const rel = store.rel(measureKey(store.layout, size));
    const expected = measureExpectedLength(size);
    if (!opts.force) {
      const head = await store.head(rel).catch(() => null);
      if (head && head.size === expected) {
        result.skipped++;
        log.debug(`measure/${size} 已存在且长度正确，跳过`);
        return;
      }
    }
    try {
      await retry(
        async () => {
          await store.putStream(rel, patternStream(expected, cfg.measurePartMiB * MIB), {
            contentType: cfg.measureContentType,
            cacheControl: cfg.measureCacheControl,
            partSize: cfg.measurePartMiB * MIB,
            metadata: { 'bmclapi-measure': String(size) },
            onProgress: (bytes) => log.debug(`measure/${size} 已写 ${bytes}/${expected}`),
          });
        },
        { retries: cfg.syncRetries, label: `measure/${size}` },
      );
      const head = await store.head(rel);
      if (!head || head.size !== expected) {
        throw new Error(`回读长度不符: ${head?.size} != ${expected}`);
      }
      result.written++;
      result.bytesUploaded += expected;
      log.info(`measure/${size} OK (${humanBytes(expected)})`);
    } catch (e) {
      result.failed.push({ size, error: (e as Error).message });
      log.error(`measure/${size} 失败: ${(e as Error).message}`);
    }
  });

  log.info(
    `measure 完成：写入 ${result.written}，跳过 ${result.skipped}，失败 ${result.failed.length}，` +
      `上传 ${humanBytes(result.bytesUploaded)}`,
  );
  return result;
}

export function measureTotalBytes(sizes: number[]): number {
  return sizes.reduce((acc, s) => acc + measureExpectedLength(s), 0);
}

export function parseMeasureSizes(spec?: string, max = getConfig().measureMax): number[] | undefined {
  if (!spec) return undefined;
  return parseRanges(spec, max);
}
