import { S3Client } from '@aws-sdk/client-s3';
import { NodeHttpHandler } from '@smithy/node-http-handler';
import { Agent as HttpsAgent } from 'node:https';
import { getConfig } from '../config.js';

/**
 * R2 的 S3 兼容端点注意事项：
 *  - region 固定 `auto`
 *  - 必须 path-style（`<endpoint>/<bucket>/<key>`），R2 不支持虚拟主机风格
 *  - SDK 默认会给 PutObject 附带 trailing checksum（`x-amz-checksum-*`），
 *    统一改成 WHEN_REQUIRED，避免 400 InvalidRequest
 */
export function s3(): S3Client {
  const c = getConfig();
  return new S3Client({
    region: 'auto',
    endpoint: c.r2Endpoint,
    credentials: { accessKeyId: c.r2AccessKey, secretAccessKey: c.r2SecretKey },
    forcePathStyle: true,
    requestChecksumCalculation: 'WHEN_REQUIRED',
    responseChecksumValidation: 'WHEN_REQUIRED',
    // 中间链路（本地透明代理/家用宽带上行）会静默掐连接：
    // 给 socket 一个硬超时，让它变成可重试的错误，而不是把进程干掉
    requestHandler: new NodeHttpHandler({
      httpsAgent: new HttpsAgent({ keepAlive: true, maxSockets: 64, timeout: 30_000 }),
      requestTimeout: getConfig().requestTimeoutMs,
      socketTimeout: getConfig().socketTimeoutMs,
      connectionTimeout: 15_000,
    }),
    // 分片/HEAD/LIST 这类幂等请求交给 SDK 重试；我们外层还有一层整对象重试
    maxAttempts: 3,
  });
}

export function bucket(): string {
  return getConfig().r2Bucket;
}
