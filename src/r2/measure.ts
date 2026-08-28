import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  PutObjectCommand,
  UploadPartCopyCommand,
} from '@aws-sdk/client-s3';
import { Readable } from 'node:stream';
import { MIB, getConfig } from '../config.js';
import { humanBytes, logger } from '../log.js';
import { mapWithConcurrency, retry } from '../util.js';
import { measureKey, measureSizesUpTo } from './keys.js';
import { bucket } from './s3.js';
import { R2Store } from './store.js';

const log = logger('measure');

/** 与上游 measure.route.ts:15 逐字节一致：Buffer.alloc(1MiB, '0066ccff', 'hex') */
export const MEASURE_PATTERN = Buffer.from('0066ccff', 'hex');

/** S3/R2 分片最小 5MiB（末片可更小） */
export const MIN_PART = 5 * MIB;

export function measureExpectedLength(sizeMiB: number): number {
  return sizeMiB * MIB;
}

export function measureTotalBytes(sizes: number[]): number {
  return sizes.reduce((acc, s) => acc + measureExpectedLength(s), 0);
}

/** 生成 `length` 字节的 pattern 流，恒定内存占用（真实上传路径用） */
export function patternStream(length: number, chunkBytes = MIB): Readable {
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
      const out = patternBytes(want, written % MEASURE_PATTERN.length);
      written += out.length;
      this.push(out);
    },
  });
}

export function patternBytes(length: number, offset = 0): Buffer {
  const out = Buffer.allocUnsafe(length);
  for (let i = 0; i < length; i++) out[i] = MEASURE_PATTERN[(offset + i) % MEASURE_PATTERN.length]!;
  return out;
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
  bytesCopied: number;
}

/**
 * 「让 R2 穷举 measure」：把 measure/0 … measure/MEASURE_MAX 全部物化成对象。
 *
 * 为什么必须物化：纯 R2 custom domain 源站没有计算能力，而主控的带宽测量走
 * `GET /measure/<size>`（实测上限 200，正文长度必须精确 = size*1MiB）。
 *
 * 怎么物化才不心疼：实测 R2 的 S3 兼容层支持 `UploadPartCopy` 带
 * `x-amz-copy-source-range`，可以在**服务端按字节范围复制**；
 * 于是只需真实上传一个 200MiB 源对象，其余尺寸由分片复制拼出来，
 * 上行从 20100 MiB 降到 200 MiB。（对照组：`CopyObject` 的 range 会被静默忽略，
 * 整对象复制，所以必须走 multipart 的 UploadPartCopy。）
 * 若哪天 R2 收回该能力，`MEASURE_MODE=upload` 退回逐个真实上传。
 */
export async function materializeMeasure(opts: {
  store?: R2Store;
  sizes?: number[];
  force?: boolean;
  jobs?: number;
  mode?: 'copy' | 'upload';
  pruneSource?: boolean;
} = {}): Promise<MeasureResult> {
  const cfg = getConfig();
  const store = opts.store ?? new R2Store();
  const sizes = opts.sizes ?? measureSizesUpTo(cfg.measureMax);
  const jobs = opts.jobs ?? cfg.measureJobs;
  const mode = opts.mode ?? cfg.measureMode;
  const result: MeasureResult = {
    total: sizes.length,
    written: 0,
    skipped: 0,
    failed: [],
    bytesUploaded: 0,
    bytesCopied: 0,
  };

  log.info(
    `穷举 measure：${sizes.length} 个对象（${sizes[0]}…${sizes[sizes.length - 1]} MiB，` +
      `合计 ${humanBytes(measureTotalBytes(sizes))}），模式 ${mode}，并发 ${jobs}`,
  );

  let srcLength = 0;
  if (mode === 'copy') srcLength = await ensureSource(store);

  await mapWithConcurrency(sizes, jobs, async (size) => {
    const rel = store.rel(measureKey(store.layout, size));
    const expected = measureExpectedLength(size);
    try {
      if (!opts.force) {
        const head = await store.head(rel).catch(() => null);
        if (head && head.size === expected) {
          result.skipped++;
          log.debug(`measure/${size} 已存在且长度正确，跳过`);
          return;
        }
      }
      await retry(
        async () => {
          if (mode === 'copy') {
            await copyFromSource(store, rel, expected, srcLength);
            result.bytesCopied += expected;
          } else {
            await store.putStream(rel, patternStream(expected, cfg.measurePartMiB * MIB), {
              contentType: cfg.measureContentType,
              cacheControl: cfg.measureCacheControl,
              partSize: Math.max(MIN_PART, cfg.measurePartMiB * MIB),
              metadata: { 'bmclapi-measure': String(size) },
            });
            result.bytesUploaded += expected;
          }
        },
        { retries: cfg.syncRetries, label: `measure/${size}` },
      );
      const head = await store.head(rel);
      if (!head || head.size !== expected) throw new Error(`回读长度不符: ${head?.size} != ${expected}`);
      if (cfg.measureVerify) await verifyMeasureContent(store, size, expected);
      result.written++;
      log.info(`measure/${size} OK (${humanBytes(expected)})`);
    } catch (e) {
      result.failed.push({ size, error: (e as Error).message });
      log.error(`measure/${size} 失败: ${(e as Error).message}`);
    }
  });

  if (mode === 'copy' && opts.pruneSource) {
    await store.delete(store.rel(cfg.measureSourceKey)).catch(() => undefined);
    log.info('已删除 measure 源对象（--prune-source）');
  }

  log.info(
    `measure 完成：写入 ${result.written}，跳过 ${result.skipped}，失败 ${result.failed.length}；` +
      `真实上行 ${humanBytes(result.bytesUploaded)}，服务端复制 ${humanBytes(result.bytesCopied)}`,
  );
  return result;
}

/** 上传（或复用）那个唯一的源对象 */
export async function ensureSource(store: R2Store): Promise<number> {
  const cfg = getConfig();
  const rel = store.rel(cfg.measureSourceKey);
  const expected = measureExpectedLength(cfg.measureMax);
  const head = await store.head(rel).catch(() => null);
  if (head && head.size === expected) {
    log.info(`measure 源对象已存在：${rel} (${humanBytes(expected)})`);
    return expected;
  }
  log.info(`上传 measure 源对象 ${rel}（${humanBytes(expected)}，唯一一次真实上行）`);
  // 源对象只有一个，串行分片容易被中间链路掐断，重试包一层
  await retry(
    async () => {
      await store.putStream(rel, patternStream(expected, cfg.measurePartMiB * MIB), {
        contentType: cfg.measureContentType,
        cacheControl: 'private, no-store',
        partSize: Math.max(MIN_PART, cfg.measurePartMiB * MIB),
        parallelParts: 4,
        metadata: { 'bmclapi-measure-source': String(cfg.measureMax) },
      });
    },
    { retries: cfg.syncRetries, label: 'measure-source' },
  );
  const after = await store.head(rel);
  if (!after || after.size !== expected) throw new Error(`源对象回读不符: ${after?.size}`);
  return expected;
}

/**
 * 服务端复制出长度为 `total` 的对象。part 固定 5MiB（满足最小分片），末片允许更小。
 */
async function copyFromSource(store: R2Store, rel: string, total: number, srcLength: number): Promise<void> {
  const cfg = getConfig();
  if (total > srcLength) throw new Error(`源对象只有 ${srcLength}B，够不到 ${total}B`);
  const key = store.key(rel);
  const client = store.client;
  const CopySource = `${bucket()}/${cfg.measureSourceKey}`;

  if (total === 0) {
    await client.send(
      new PutObjectCommand({ Bucket: bucket(), Key: key, Body: Buffer.alloc(0), ...measureHttpMeta(String(total)) }),
    );
    return;
  }

  const mp = await client.send(
    new CreateMultipartUploadCommand({ Bucket: bucket(), Key: key, ...measureHttpMeta(String(total / MIB)) }),
  );
  const UploadId = mp.UploadId!;
  const parts: { ETag: string; PartNumber: number }[] = [];
  try {
    let offset = 0;
    let partNumber = 1;
    while (offset < total) {
      const end = Math.min(offset + MIN_PART, total) - 1;
      const r = await client.send(
        new UploadPartCopyCommand({
          Bucket: bucket(),
          Key: key,
          UploadId,
          PartNumber: partNumber,
          CopySource,
          CopySourceRange: `bytes=${offset}-${end}`,
        }),
      );
      const etag = r.CopyPartResult?.ETag;
      if (!etag) throw new Error(`UploadPartCopy part ${partNumber} 没有返回 ETag`);
      parts.push({ ETag: etag, PartNumber: partNumber });
      offset = end + 1;
      partNumber++;
    }
    await client.send(
      new CompleteMultipartUploadCommand({ Bucket: bucket(), Key: key, UploadId, MultipartUpload: { Parts: parts } }),
    );
  } catch (e) {
    await client
      .send(new AbortMultipartUploadCommand({ Bucket: bucket(), Key: key, UploadId }))
      .catch(() => undefined);
    throw e;
  }
}

function measureHttpMeta(sizeLabel: string) {
  const cfg = getConfig();
  return {
    ContentType: cfg.measureContentType,
    CacheControl: cfg.measureCacheControl,
    Metadata: { 'bmclapi-measure': sizeLabel, 'bmclapi-via': 'server-side-copy' },
  };
}

/** 抽样校验：头/尾若干字节必须仍是 pattern（长度对了不等于内容对） */
async function verifyMeasureContent(store: R2Store, size: number, expected: number): Promise<void> {
  const rel = store.rel(measureKey(store.layout, size));
  if (expected === 0) return;
  const head = await store.get(rel, { start: 0, end: Math.min(1023, expected - 1) });
  if (!head || !assertPatternBytes(head, 0)) throw new Error(`measure/${size} 头部 pattern 不符`);
  const tailFrom = Math.max(0, expected - 1024);
  const tail = await store.get(rel, { start: tailFrom, end: expected - 1 });
  if (!tail || !assertPatternBytes(tail, tailFrom % MEASURE_PATTERN.length)) {
    throw new Error(`measure/${size} 尾部 pattern 不符`);
  }
}

export { measureSizesUpTo };
