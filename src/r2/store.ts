import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  UploadPartCommand,
  type _Object,
} from '@aws-sdk/client-s3';
import { createHash } from 'node:crypto';
import { Readable } from 'node:stream';
import { getConfig } from '../config.js';
import { logger } from '../log.js';
import type { HashAlg } from '../types.js';
import { hashAlgOf } from '../util.js';
import { withoutPrefix, type KeyLayout } from './keys.js';
import { bucket, s3 } from './s3.js';

const log = logger('r2');

export interface ObjHead {
  key: string;
  size: number;
  etag?: string;
  contentType?: string;
  /** customMetadata: 规范路径，排障用 */
  path?: string;
}

export interface PutMeta {
  contentType?: string;
  contentDisposition?: string;
  cacheControl?: string;
  metadata?: Record<string, string>;
}

export interface PutStreamOptions extends PutMeta {
  /** 给定则边上传边校验，不通过就 AbortMultipartUpload，坏字节绝不落桶 */
  expectedHash?: string;
  partSize?: number;
  /** 回调节流：每写入一个分片报告累计字节 */
  onProgress?: (bytes: number) => void;
  /** 并发上传的分片数（大文件吞吐关键） */
  parallelParts?: number;
}

export class R2Store {
  readonly layout: KeyLayout;
  readonly client = s3();
  readonly bucketName = bucket();

  constructor(layout: KeyLayout = { prefix: getConfig().r2Prefix }) {
    this.layout = layout;
  }

  key(rel: string): string {
    return this.layout.prefix + rel;
  }

  rel(fullKey: string): string {
    return withoutPrefix(this.layout, fullKey);
  }

  /** 对象在源站上的公网 URL（数据面走 R2 custom domain，不经过本进程） */
  publicUrl(rel: string): string {
    return `${getConfig().originBase}/${this
      .rel(this.key(rel))
      .split('/')
      .map(encodeURIComponent)
      .join('/')}`;
  }

  async head(rel: string): Promise<ObjHead | null> {
    const key = this.key(rel);
    try {
      const res = await this.client.send(new HeadObjectCommand({ Bucket: this.bucketName, Key: key }));
      return {
        key,
        size: Number(res.ContentLength ?? 0),
        etag: res.ETag?.replace(/"/g, ''),
        contentType: res.ContentType ?? undefined,
        path: res.Metadata?.['bmclapi-path'],
      };
    } catch (e) {
      if (isNotFound(e)) return null;
      throw e;
    }
  }

  async exists(rel: string): Promise<boolean> {
    return (await this.head(rel)) !== null;
  }

  /** 遍历某相对前缀下全部对象（1000/页 自动翻页） */
  async *list(relPrefix = ''): AsyncGenerator<_Object> {
    const prefix = this.key(relPrefix);
    let token: string | undefined;
    do {
      const res = await this.client.send(
        new ListObjectsV2Command({
          Bucket: this.bucketName,
          Prefix: prefix,
          ContinuationToken: token,
          MaxKeys: 1000,
        }),
      );
      for (const o of res.Contents ?? []) yield o;
      token = res.IsTruncated ? res.NextContinuationToken : undefined;
    } while (token);
  }

  async putBuffer(rel: string, body: Buffer, meta: PutMeta = {}): Promise<void> {
    if (getConfig().dryRun) {
      log.info(`[dry-run] put ${rel} (${body.length}B)`);
      return;
    }
    await this.client.send(
      new PutObjectCommand({
        Bucket: this.bucketName,
        Key: this.key(rel),
        Body: body,
        ...httpMeta(meta),
      }),
    );
  }

  /**
   * 流式 multipart 写入。R2 最小分片 5MiB；不足一个分片的小对象退回单次 PutObject。
   */
  async putStream(rel: string, body: Readable, opts: PutStreamOptions = {}): Promise<void> {
    const partSize = opts.partSize ?? 5 * 1024 * 1024;
    // 兜底 error 监听：分片并发等待（drainOne）或流被提前 destroy 时，底层
    // （fetch body / undici）的错误事件若无监听器会触发 Unhandled 'error' event
    // 直接崩溃。noop 不吞错——for-await 依然能捕获错误并走 abort 路径。
    body.on('error', () => undefined);
    if (getConfig().dryRun) {
      let total = 0;
      for await (const c of body) total += (c as Buffer).length;
      log.info(`[dry-run] stream ${rel} (${total}B)`);
      return;
    }
    const key = this.key(rel);
    const hash = opts.expectedHash ? createHash(hashAlgOf(opts.expectedHash)) : undefined;
    // 状态提到 try 外：CreateMultipartUpload 失败时 catch 也能幂等收尾
    const inflight = new Set<Promise<void>>();
    let abort = async () => undefined;
    try {
      const mp = await this.client.send(
        new CreateMultipartUploadCommand({ Bucket: this.bucketName, Key: key, ...httpMeta(opts) }),
      );
      const UploadId = mp.UploadId!;
      abort = async () => {
        await this.client
          .send(new AbortMultipartUploadCommand({ Bucket: this.bucketName, Key: key, UploadId }))
          .catch((e) => log.warn('abort multipart 失败', (e as Error).message));
      };
      const parts: { ETag: string; PartNumber: number }[] = [];
      // 分片并发上传：链路 RTT 高时，串行分片会把吞吐压到单连接水平
      const limit = Math.max(1, opts.parallelParts ?? getConfig().uploadParallelParts);
      let carried = Buffer.alloc(0);
      let partNumber = 1;
      let sent = 0;
      let failed: unknown;

      const drainOne = async () => {
        while (inflight.size >= limit) await Promise.race(inflight);
      };

      for await (const chunk of body) {
        const c = chunk as Buffer;
        hash?.update(c as Uint8Array);
        carried = carried.length === 0 ? Buffer.from(c) : Buffer.concat([carried, c]);
        while (carried.length >= partSize) {
          const part = Buffer.from(carried.subarray(0, partSize));
          carried = Buffer.from(carried.subarray(partSize));
          const no = partNumber++;
          await drainOne();
          const task = (async () => {
            if (failed) return;
            const p = await this.uploadPart(key, UploadId, no, part);
            parts.push(p);
            sent += part.length;
            opts.onProgress?.(sent);
          })();
          // 只在 finally 之后的那条链上挂 catch，否则 Promise.prototype.finally
          // 返回的新 promise 会变成 unhandled rejection 直接干掉进程
          const tracked = task
            .catch((e) => {
              failed ??= e;
            })
            .finally(() => {
              inflight.delete(tracked);
            });
          inflight.add(tracked);
        }
      }
      await Promise.allSettled(inflight);
      if (failed) throw failed;

      const actual = hash?.digest('hex');
      if (opts.expectedHash && actual !== opts.expectedHash.toLowerCase()) {
        throw new Error(`校验失败: 期望 ${opts.expectedHash} 实际 ${actual}`);
      }
      if (parts.length === 0) {
        await this.client.send(
          new PutObjectCommand({ Bucket: this.bucketName, Key: key, Body: carried, ...httpMeta(opts) }),
        );
        opts.onProgress?.(carried.length);
        return;
      }
      if (carried.length > 0) {
        parts.push(await this.uploadPart(key, UploadId, partNumber, carried));
        sent += carried.length;
        opts.onProgress?.(sent);
      }
      parts.sort((a, b) => a.PartNumber - b.PartNumber);
      await this.client.send(
        new CompleteMultipartUploadCommand({
          Bucket: this.bucketName,
          Key: key,
          UploadId,
          MultipartUpload: { Parts: parts },
        }),
      );
    } catch (err) {
      await Promise.allSettled(inflight);
      await abort();
      throw err;
    }
  }

  private async uploadPart(key: string, UploadId: string, PartNumber: number, Body: Buffer) {
    const res = await this.client.send(
      new UploadPartCommand({ Bucket: this.bucketName, Key: key, UploadId, PartNumber, Body }),
    );
    return { ETag: res.ETag!, PartNumber };
  }

  /** 自检用：读取（可只取一段） */
  async get(rel: string, range?: { start?: number; end?: number }): Promise<Buffer | null> {
    try {
      const res = await this.client.send(
        new GetObjectCommand({
          Bucket: this.bucketName,
          Key: this.key(rel),
          Range: range ? `bytes=${range.start ?? 0}-${range.end ?? ''}` : undefined,
        }),
      );
      return Buffer.from(await res.Body!.transformToByteArray());
    } catch (e) {
      if (isNotFound(e)) return null;
      throw e;
    }
  }

  async delete(rel: string): Promise<void> {
    if (getConfig().dryRun) return log.info(`[dry-run] delete ${rel}`);
    await this.client.send(new DeleteObjectCommand({ Bucket: this.bucketName, Key: this.key(rel) }));
  }

  /** 批量删除（1000/请求） */
  async deleteMany(rels: string[]): Promise<number> {
    if (rels.length === 0) return 0;
    if (getConfig().dryRun) {
      log.info(`[dry-run] delete ${rels.length} 个对象`);
      return 0;
    }
    let deleted = 0;
    for (let i = 0; i < rels.length; i += 1000) {
      const chunk = rels.slice(i, i + 1000);
      await this.client.send(
        new DeleteObjectsCommand({
          Bucket: this.bucketName,
          Delete: { Objects: chunk.map((rel) => ({ Key: this.key(rel) })), Quiet: true },
        }),
      );
      deleted += chunk.length;
    }
    return deleted;
  }
}

function httpMeta(meta: PutMeta) {
  return {
    ContentType: meta.contentType,
    ContentDisposition: meta.contentDisposition,
    CacheControl: meta.cacheControl,
    Metadata: normalizeMeta(meta.metadata),
  };
}

function normalizeMeta(metadata?: Record<string, string>): Record<string, string> | undefined {
  if (!metadata) return undefined;
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(metadata)) {
    // S3 user metadata 只允许 ASCII 且总长受限，统一小写 key
    out[k.toLowerCase()] = String(v).replace(/[^\x20-\x7e]/g, '_').slice(0, 200);
  }
  return out;
}

export function isNotFound(e: unknown): boolean {
  const err = e as { name?: string; Code?: string; $metadata?: { httpStatusCode?: number }; __type?: string };
  const code = err?.Code ?? err?.name ?? err?.__type ?? '';
  return err?.$metadata?.httpStatusCode === 404 || code === 'NoSuchKey' || code === 'NotFound';
}

export type { HashAlg };
