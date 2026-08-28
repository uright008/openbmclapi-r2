import { createHash } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import {
  DOWNLOAD_PREFIX,
  MEASURE_PREFIX,
  basenameOf,
  downloadKey,
  hashFromDownloadKey,
  isDownloadKey,
  isMeasureKey,
  keyForRequestPath,
  measureKey,
  measureSizesUpTo,
  normalizeRequestPath,
  requestPathForKey,
} from '../src/r2/keys.js';

const L = { prefix: '' };
const LP = { prefix: 'nodes/1/' };

describe('key = 请求路径（忽略查询串）', () => {
  it('主控发给启动器的两种 URL 都能 1:1 映射成 key', () => {
    // 实测形态：https://node:443/download/<sha1>?name=&s=&e=
    const hash = 'c0de5c449687b39537226061fe3f2600ae77bf87';
    expect(keyForRequestPath(L, `/download/${hash}?name=1.20.1.json&s=dUHc8xkHnTuiqRnSXH_vw_3eM-Q&e=mtbg31h9`)).toBe(
      `download/${hash}`,
    );
    expect(keyForRequestPath(L, '/measure/12?s=xxx&e=yyy')).toBe('measure/12');
  });

  it('key 可反向还原成请求路径', () => {
    expect(requestPathForKey(L, 'download/abc')).toBe('/download/abc');
    expect(requestPathForKey(LP, 'nodes/1/measure/7')).toBe('/measure/7');
  });

  it('md5(32) 与 sha1(40) 都接受，统一小写', () => {
    expect(downloadKey(L, '9'.repeat(32))).toBe(`${DOWNLOAD_PREFIX}${'9'.repeat(32)}`);
    expect(downloadKey(L, 'A'.repeat(40))).toBe(`${DOWNLOAD_PREFIX}${'a'.repeat(40)}`);
    expect(() => downloadKey(L, 'not-a-hash')).toThrow();
  });

  it('前缀参与 key 但不参与 URL', () => {
    expect(keyForRequestPath(LP, '/measure/9')).toBe(`${MEASURE_PREFIX.replace('measure/', 'nodes/1/measure/')}9`);
    expect(normalizeRequestPath(requestPathForKey(LP, 'nodes/1/measure/9'))).toBe('measure/9');
  });

  it('拒绝路径穿越与畸形路径', () => {
    expect(() => keyForRequestPath(L, '/download/../../etc/passwd')).toThrow();
    expect(() => keyForRequestPath(L, '///')).toThrow();
    expect(() => keyForRequestPath(L, '/a/./b')).toThrow();
  });

  it('折叠多余斜杠', () => {
    expect(normalizeRequestPath('//download///abc')).toBe('download/abc');
  });

  it('分类只认前缀，measure 永不被 GC 误伤', () => {
    expect(isDownloadKey(L, 'download/aa')).toBe(true);
    expect(isDownloadKey(L, 'measure/1')).toBe(false);
    expect(isMeasureKey(L, 'measure/1')).toBe(true);
    expect(hashFromDownloadKey(L, `download/${'b'.repeat(40)}`)).toBe('b'.repeat(40));
    expect(hashFromDownloadKey(L, 'download/短')).toBeUndefined();
  });

  it('穷举尺寸 = 0..200（协议上限）', () => {
    const sizes = measureSizesUpTo(200);
    expect(sizes).toHaveLength(201);
    expect(sizes[0]).toBe(0);
    expect(sizes.at(-1)).toBe(200);
    expect(() => measureKey(L, 201.5)).toThrow();
  });

  it('basenameOf 用来生成 Content-Disposition（对应原版 nginx 的 ?name=）', () => {
    expect(basenameOf('/maven/com/mojang/patchy/1.3.9/patchy-1.3.9.jar')).toBe('patchy-1.3.9.jar');
    expect(basenameOf('/a/b.jar?name=x')).toBe('b.jar');
  });
});

describe('与原版实现的等价性', () => {
  it('checkSign(原版 util.ts:10-20) 对 /download/<hash> 的签名对象就是 hash 本身', () => {
    const secret = 'test-secret';
    const hash = 'c0de5c449687b39537226061fe3f2600ae77bf87';
    const e = (Date.now() + 60_000).toString(36);
    const s = createHash('sha1')
      .update(secret)
      .update(hash)
      .update(e)
      .digest('base64url');
    // 我们的 key 只由 path 决定，与 s/e 无关 => 同一个 key
    expect(keyForRequestPath(L, `/download/${hash}?s=${s}&e=${e}`)).toBe(keyForRequestPath(L, `/download/${hash}`));
    expect(hashFromDownloadKey(L, `download/${hash}`)).toBe(hash);
  });

  it('measure 的签名对象是 /measure/<size>，同样不影响 key', () => {
    expect(keyForRequestPath(L, '/measure/200')).toBe('measure/200');
  });

  it('原版用 hashToFilename 分片，我们改用请求路径（弃用分片布局）', () => {
    const hash = 'c0de5c449687b39537226061fe3f2600ae77bf87';
    const upstreamLike = `${hash.substring(0, 2)}/${hash}`; // util.ts:5-8
    expect(downloadKey(L, hash)).not.toBe(upstreamLike);
    expect(downloadKey(L, hash)).toBe(`download/${hash}`);
  });
});
