import { config } from 'dotenv'; config();
import { S3Client, PutObjectCommand } from '@aws-sdk/client-s3';
import { NodeHttpHandler } from '@smithy/node-http-handler';
import { Agent } from 'node:https';
const mk = (max) => new S3Client({
  region: 'auto', endpoint: process.env.R2_API.replace(/\/$/, ''), forcePathStyle: true,
  credentials: { accessKeyId: process.env.R2_AK, secretAccessKey: process.env.R2_SK },
  requestHandler: new NodeHttpHandler({ httpsAgent: new Agent({ keepAlive: true, maxSockets: 64 }), requestTimeout: 600000, socketTimeout: 120000 }),
  maxAttempts: 3,
});
const MiB = 1 << 20;
for (const [streams, sizeMiB] of [[1, 20], [4, 20], [8, 20], [16, 20]]) {
  const body = Buffer.alloc(sizeMiB * MiB, 'ab', 'hex');
  const t0 = Date.now();
  await Promise.all(Array.from({ length: streams }, (_, i) =>
    mk(streams).send(new PutObjectCommand({ Bucket: process.env.R2_BUCKET, Key: `bench/p${streams}-${i}`, Body: body }))));
  const s = (Date.now() - t0) / 1000;
  console.log(`PUT  并发 ${String(streams).padStart(2)} × ${sizeMiB}MiB -> ${(streams * sizeMiB / s).toFixed(2)} MiB/s 聚合 (${s.toFixed(1)}s)`);
}
