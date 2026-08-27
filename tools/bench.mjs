#!/usr/bin/env node
/**
 * 网络与能力探针（一次性）：
 *  1) R2 上行/下行吞吐
 *  2) R2 是否支持 UploadPartCopy 的 copy-source-range —— 若支持，measure 穷举
 *     就可以「服务端复制 measure/1 N 次」完成，完全不用上传 19.6GiB
 *  3) speed.cloudflare.com 的链路基线
 */
import { config as loadDotenv } from 'dotenv';
loadDotenv();
import {
  S3Client,
  PutObjectCommand,
  GetObjectCommand,
  CreateMultipartUploadCommand,
  UploadPartCopyCommand,
  CompleteMultipartUploadCommand,
  AbortMultipartUploadCommand,
  HeadObjectCommand,
  CopyObjectCommand,
  DeleteObjectCommand,
} from '@aws-sdk/client-s3';

const s3 = new S3Client({
  region: 'auto',
  endpoint: process.env.R2_API.replace(/\/$/, ''),
  credentials: { accessKeyId: process.env.R2_AK, secretAccessKey: process.env.R2_SK },
  forcePathStyle: true,
  requestChecksumCalculation: 'WHEN_REQUIRED',
  responseChecksumValidation: 'WHEN_REQUIRED',
});
const Bucket = process.env.R2_BUCKET;
const MiB = 1024 * 1024;

const time = async (label, fn) => {
  const t0 = Date.now();
  try {
    const bytes = await fn();
    const s = (Date.now() - t0) / 1000;
    console.log(`${label.padEnd(34)} ${(bytes / s / MiB).toFixed(2)} MiB/s  (${bytes}B / ${s.toFixed(1)}s)`);
  } catch (e) {
    console.log(`${label.padEnd(34)} FAILED: ${e.name} ${String(e.message).slice(0, 160)}`);
    return undefined;
  }
};

const payload = Buffer.alloc(50 * MiB, '0123456789abcdef', 'hex');
await time('PutObject 50MiB', async () => {
  await s3.send(new PutObjectCommand({ Bucket, Key: 'bench/blob50', Body: payload }));
  return payload.length;
});
await time('GetObject 50MiB', async () => {
  const r = await s3.send(new GetObjectCommand({ Bucket, Key: 'bench/blob50' }));
  const b = Buffer.from(await r.Body.transformToByteArray());
  return b.length;
});

// ---- UploadPartCopy with range ----
const copyOk = await time('UploadPartCopy(range) 试算', async () => {
  const mp = await s3.send(new CreateMultipartUploadCommand({ Bucket, Key: 'bench/from-copy' }));
  try {
    const r = await s3.send(
      new UploadPartCopyCommand({
        Bucket,
        Key: 'bench/from-copy',
        UploadId: mp.UploadId,
        PartNumber: 1,
        CopySource: `${Bucket}/bench/blob50`,
        CopySourceRange: 'bytes=0-4194303', // 4MiB（R2 最小分片 5MiB，这里故意的，看报什么错）
      }),
    );
    console.log('   UploadPartCopy 返回:', JSON.stringify(r.CopyPartResult?.ETag ?? r).slice(0, 120));
    return 4 * MiB;
  } finally {
    await s3.send(new AbortMultipartUploadCommand({ Bucket, Key: 'bench/from-copy', UploadId: mp.UploadId })).catch(() => {});
  }
});
void copyOk;

// ---- CopyObject 带 range ----
await time('CopyObject(CopySourceRange) 试算', async () => {
  await s3.send(
    new CopyObjectCommand({
      Bucket,
      Key: 'bench/copy-ranged',
      CopySource: `${Bucket}/bench/blob50`,
      // @ts-expect-error R2 可能不支持该字段
      CopySourceRange: 'bytes=0-1048575',
    }),
  );
  const h = await s3.send(new HeadObjectCommand({ Bucket, Key: 'bench/copy-ranged' }));
  console.log('   复制后大小:', h.ContentLength);
  return h.ContentLength ?? 0;
});

for (const k of ['bench/blob50', 'bench/copy-ranged']) {
  await s3.send(new DeleteObjectCommand({ Bucket, Key: k })).catch(() => {});
}

// ---- 链路基线 ----
for (const [label, url] of [
  ['speed.cloudflare down 50MB', 'https://speed.cloudflare.com/__down?bytes=52428800'],
]) {
  await time(label, async () => {
    const res = await fetch(url);
    const buf = Buffer.from(await res.arrayBuffer());
    return buf.length;
  });
}
console.log('done');
