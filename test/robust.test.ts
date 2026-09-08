import { describe, expect, it } from 'vitest';
import { Semaphore, sleep } from '../src/util.js';
import { TokenHttpError, isRetryableTokenError } from '../src/control/token.js';

describe('Semaphore：注册类操作限流', () => {
  it('同时跑的 never 超过 limit，且失败不卡住排队', async () => {
    const sem = new Semaphore(2);
    let live = 0;
    let peak = 0;
    const jobs = Array.from({ length: 6 }, (_, i) =>
      sem.run(async () => {
        live++;
        peak = Math.max(peak, live);
        await sleep(10);
        live--;
        if (i === 3) throw new Error('单个失败');
        return i;
      }).catch((e) => (e as Error).message),
    );
    const rs = await Promise.all(jobs);
    expect(peak).toBeLessThanOrEqual(2);
    expect(rs).toContain('单个失败');
    expect(rs.filter((r) => typeof r === 'number')).toHaveLength(5);
  });

  it('非法 limit 直接报错', () => {
    expect(() => new Semaphore(0)).toThrow();
  });
});

describe('token 错误分类：限流/5xx 才重试，4xx 直接抛', () => {
  it('429 / 5xx / 网络层可重试', () => {
    expect(isRetryableTokenError(new TokenHttpError(429, 'x'))).toBe(true);
    expect(isRetryableTokenError(new TokenHttpError(500, 'x'))).toBe(true);
    expect(isRetryableTokenError(new TokenHttpError(0, '请求失败'))).toBe(true);
    expect(isRetryableTokenError(new TypeError('fetch failed'))).toBe(true);
  });

  it('400/401/403 不重试（密钥错、cluster 不存在，重试没用）', () => {
    expect(isRetryableTokenError(new TokenHttpError(400, 'x'))).toBe(false);
    expect(isRetryableTokenError(new TokenHttpError(401, 'x'))).toBe(false);
    expect(isRetryableTokenError(new TokenHttpError(403, 'x'))).toBe(false);
  });
});
