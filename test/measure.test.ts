import { readFileSync } from 'node:fs';
import { Readable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { MIB } from '../src/config.js';
import { downloadKey, measureKey } from '../src/r2/keys.js';
import {
  MEASURE_PATTERN,
  MIN_PART,
  assertPatternBytes,
  measureExpectedLength,
  measureTotalBytes,
  patternBytes,
  patternStream,
} from '../src/r2/measure.js';
import { measureSizesUpTo } from '../src/r2/keys.js';

const collect = async (r: Readable): Promise<Buffer> => {
  const chunks: Buffer[] = [];
  for await (const c of r) chunks.push(c as Buffer);
  return Buffer.concat(chunks);
};

describe('measure 正文与原版逐字节一致', () => {
  it('pattern 就是 Buffer.alloc(1MiB, "0066ccff", "hex")', () => {
    expect(MEASURE_PATTERN.toString('hex')).toBe('0066ccff');
    const upstreamLike = Buffer.alloc(MIB, '0066ccff', 'hex');
    expect(patternBytes(upstreamLike.length)).toEqual(upstreamLike);
  });

  it('patternStream 长度精确、跨 chunk 边界不错位', async () => {
    for (const size of [0, 1, 3, 7]) {
      // 用与 pattern 长度互质的 chunk，逼出错位 bug
      const buf = await collect(patternStream(measureExpectedLength(size), 333 * 1024 + 7));
      expect(buf.length).toBe(size * MIB);
      expect(assertPatternBytes(buf)).toBe(true);
    }
  });

  it('分片复制的 5MiB 边界两侧内容连续（服务端复制方案的正确性前提）', async () => {
    const size = 6;
    const buf = await collect(patternStream(measureExpectedLength(size), MIB));
    const at = MIN_PART;
    expect(buf.subarray(at - 4, at + 4).toString('hex')).toBe('0066ccff0066ccff');
    expect(assertPatternBytes(buf.subarray(at - 8192, at + 8192), (at - 8192) % 4)).toBe(true);
  });

  it('长度必须是 size*1MiB，非整倍数直接拒绝', () => {
    expect(measureExpectedLength(200)).toBe(209_715_200);
    expect(() => patternStream(12345)).toThrow(/整数倍/);
  });

  it('穷举 0..200 合计 20100 MiB，对象名就是请求路径', () => {
    const sizes = measureSizesUpTo(200);
    expect(sizes).toHaveLength(201);
    expect(measureTotalBytes(sizes)).toBe(20100 * MIB);
    expect(measureKey({ prefix: '' }, 200)).toBe('measure/200');
  });

  it('pattern 常量与控制台源码同源（防漂移）', () => {
    const src = readFileSync(new URL('../src/r2/measure.ts', import.meta.url), 'utf8');
    expect(src).toContain("'0066ccff'");
    expect(src).toContain('UploadPartCopyCommand');
  });
});

describe('measure 与 download 的 key 不互相污染', () => {
  it('GC 只按 download/ 前缀列举，measure 永不被删', () => {
    const L = { prefix: '' };
    expect(downloadKey(L, 'f'.repeat(40))).toBe('download/' + 'f'.repeat(40));
    expect(measureKey(L, 1)).toBe('measure/1');
    expect(measureKey(L, 1).startsWith('download/')).toBe(false);
  });
});
