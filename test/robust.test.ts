import { describe, expect, it } from 'vitest';
import { Semaphore, sleep } from '../src/util.js';
import { TokenHttpError, isRetryableTokenError } from '../src/control/token.js';
import { isRateLimitError } from '../src/control/socket.js';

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

describe('限流识别：认出来只退避、不重建连接', () => {
  it('429 / Too many requests / rate limit / 限流都认', () => {
    expect(isRateLimitError(new Error('port-check 被主控拒绝: 429'))).toBe(true);
    expect(isRateLimitError(new Error('enable 被主控拒绝: {"message":"Too many requests"}'))).toBe(true);
    expect(isRateLimitError(new Error('Rate limit exceeded, slow down'))).toBe(true);
    expect(isRateLimitError(new Error('请求太快，被限流了'))).toBe(true);
  });

  it('普通拒绝/超时不算限流（该重连重连、该失败失败）', () => {
    expect(isRateLimitError(new Error('port-check 被主控拒绝: 检查端口失败'))).toBe(false);
    expect(isRateLimitError(new Error('kicked by server（回执为假）'))).toBe(false);
    expect(isRateLimitError(new Error('socket.io 连接超时'))).toBe(false);
  });
});
