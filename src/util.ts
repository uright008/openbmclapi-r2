import { createHash } from 'node:crypto';
import { logger } from './log.js';
import type { HashAlg } from './types.js';

export function hashAlgOf(hash: string): HashAlg {
  // 上游 file.ts:3-12：32 位按 md5，其它按 sha1
  return hash.length === 32 ? 'md5' : 'sha1';
}

export function digestOf(buf: Buffer | Uint8Array, alg: HashAlg): string {
  return createHash(alg).update(buf as Uint8Array).digest('hex');
}

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export async function backoff(attempt: number, base = 500, cap = 30_000): Promise<void> {
  const jitter = 0.5 + Math.random();
  await sleep(Math.min(cap, base * 2 ** attempt) * jitter);
}

export interface RetryOptions {
  retries: number;
  /** 返回 false 表示不该重试（例如 404：文件本身不存在） */
  shouldRetry?: (err: unknown, attempt: number) => boolean;
  label?: string;
  onFailed?: (err: unknown, attempt: number) => Promise<void> | void;
}

const log = logger('retry');

export async function retry<T>(fn: (attempt: number) => Promise<T>, opts: RetryOptions): Promise<T> {
  let lastErr: unknown;
  for (let attempt = 0; attempt <= opts.retries; attempt++) {
    try {
      return await fn(attempt);
    } catch (err) {
      lastErr = err;
      const retryable = opts.shouldRetry ? opts.shouldRetry(err, attempt) : true;
      if (!retryable || attempt === opts.retries) break;
      await opts.onFailed?.(err, attempt);
      log.debug(`${opts.label ?? 'op'} 第 ${attempt + 1} 次失败，退避重试: ${msg(err)}`);
      await backoff(attempt);
    }
  }
  throw lastErr;
}

export function msg(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
}

/** 简易并发池：保持输入顺序无关，错误不中断其余任务 */
export async function mapWithConcurrency<T>(
  items: Iterable<T>,
  limit: number,
  worker: (item: T, index: number) => Promise<void>,
): Promise<void> {
  const queue = [...items];
  let idx = 0;
  const runners = Array.from({ length: Math.max(1, limit) }, async () => {
    for (;;) {
      const i = idx++;
      const item = queue[i];
      if (item === undefined) return;
      await worker(item, i);
    }
  });
  await Promise.all(runners);
}

export function pick<T>(arr: T[], n: number): T[] {
  const out: T[] = [];
  for (let i = 0; i < n && i < arr.length; i++) out.push(arr[i]!);
  return out;
}

export function parseRanges(spec: string, max: number): number[] {
  // "0,1,10-20" -> [0,1,10,11,...,20]
  const out = new Set<number>();
  for (const part of spec.split(',')) {
    const t = part.trim();
    if (!t) continue;
    const m = t.match(/^(\d+)(?:-(\d+))?$/);
    if (!m) throw new Error(`无法解析范围: ${t}`);
    const from = Number(m[1]);
    const to = m[2] === undefined ? from : Number(m[2]);
    for (let i = from; i <= to; i++) if (i <= max) out.add(i);
  }
  return [...out].sort((a, b) => a - b);
}

/**
 * 简易信号量：同一时刻最多放行 limit 个异步操作。
 * 用途：port-check/enable 是主控真机探测，10 个 cluster 一起上就是 burst，
 * 排队进、失败不影响排队的其它任务。
 */
export class Semaphore {
  private active = 0;
  private readonly queue: (() => void)[] = [];

  constructor(private readonly limit: number) {
    if (!Number.isInteger(limit) || limit < 1) throw new Error(`Semaphore limit 非法: ${limit}`);
  }

  async run<T>(fn: () => Promise<T>): Promise<T> {
    if (this.active >= this.limit) {
      await new Promise<void>((r) => this.queue.push(r));
    }
    this.active++;
    try {
      return await fn();
    } finally {
      this.active--;
      this.queue.shift()?.();
    }
  }
}
