import { S3Client } from '@aws-sdk/client-s3';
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
    maxAttempts: 0, // 我们自己管重试，避免双重放大
  });
}

export function bucket(): string {
  return getConfig().r2Bucket;
}
