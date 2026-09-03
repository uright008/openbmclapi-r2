import { describe, expect, it } from 'vitest';
import { scanBucket } from '../src/sync/sync.js';

const HEX = '0123456789abcdef';

/** 16 段 hex 首字符里每段取 n 个 download 对象（hash 前 4 位可直接当 size 断言） */
function bucketWith(perChar: number): Map<string, number> {
  const out = new Map<string, number>();
  for (const c of HEX) {
    for (let i = 0; i < perChar; i++) {
      const hash = `${c}${i.toString(16)}${'0'.repeat(38)}`;
      out.set(`download/${hash}`, parseInt(hash.slice(0, 4), 16));
    }
  }
  return out;
}

/** 假 R2Store：按 prefix 枚举，每次调用带一点延迟以便观察并发 */
function fakeStore(bucket: Map<string, number>, latencyMs = 3) {
  let active = 0;
  let maxActive = 0;
  return {
    rel: (key: string) => key, // 简化 layout：无桶前缀
    async *list(prefix: string) {
      active++;
      maxActive = Math.max(maxActive, active);
      try {
        await new Promise((r) => setTimeout(r, latencyMs));
        for (const [key, size] of bucket) {
          if (key.startsWith(prefix)) yield { Key: key, Size: size };
        }
      } finally {
        active--;
      }
    },
    maxActive: () => maxActive,
  };
}

describe('scanBucket 按 hash 首字符分段并行列举', () => {
  it('16 段全部收齐：不丢、不重、size 与对象一致', async () => {
    const bucket = bucketWith(3); // 16 × 3 = 48 个对象
    const store = fakeStore(bucket);
    const out = await scanBucket(store, 8);
    expect(out.size).toBe(48);
    for (const [fullKey, size] of bucket) {
      const hash = fullKey.slice('download/'.length);
      expect(out.get(hash)).toBe(size);
    }
  });

  it('空桶返回空 Map（16 段都空也正常结束）', async () => {
    const out = await scanBucket(fakeStore(new Map()), 16);
    expect(out.size).toBe(0);
  });

  it('分段确实并发：jobs=4 时 16 段由多个 worker 同时列举', async () => {
    const store = fakeStore(bucketWith(3), 5);
    await scanBucket(store, 4);
    const max = store.maxActive();
    expect(max).toBeGreaterThanOrEqual(2);
    expect(max).toBeLessThanOrEqual(4);
  });

  it('download 前缀以外的对象（measure/ 等）不会被扫进来', async () => {
    const bucket = new Map<string, number>([
      ['measure/1', 1024],
      ['measure/200', 200 * 1024 * 1024],
      ['.internal/measure-source', 1024],
    ]);
    bucket.set('download/' + '0'.repeat(40), 1);
    const out = await scanBucket(fakeStore(bucket), 16);
    expect(out.size).toBe(1);
    expect(out.get('0'.repeat(40))).toBe(1);
  });
});
