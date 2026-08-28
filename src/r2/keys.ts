/**
 * R2 对象 key 的唯一规则：
 *
 *   key = 数据面「请求路径」（去掉开头的 `/`、去掉查询串）
 *
 * 主控发给启动器的 URL 只有两种形态（docs/PROTOCOL.md §2）：
 *   https://<node>:<port>/download/<hash>?name=<basename>&s=<sign>&e=<expiry>
 *   https://<node>:<port>/measure/<n>
 * 查询串与内容完全无关（签名 s/e、下载文件名 name），因此：
 *   - 对象 key 只由 pathname 决定，R2 custom domain 直接把 URL path 当 key 查找；
 *   - 不做任何签名校验（这就是「不要管请求查询串」）；
 *   - 原版 `<hash前2>/<hash>` 的文件系统分片布局在这里没有意义，弃用。
 */

export const DOWNLOAD_PREFIX = 'download/';
export const MEASURE_PREFIX = 'measure/';

export interface KeyLayout {
  /** 桶内前缀，例如 '' 或 'v1/' */
  prefix: string;
}

/** 把任意请求路径规整成安全 key：去前导斜杠、折叠多斜杠、拒绝 `..` */
export function normalizeRequestPath(pathname: string): string {
  const cleaned = pathname
    .split('?')[0]!
    .split('#')[0]!
    .replace(/\/+/g, '/')
    .replace(/^\/+/, '')
    .trim();
  if (!cleaned) return '';
  const segments = cleaned.split('/');
  if (segments.some((s) => s === '..' || s === '.' || s === '')) {
    throw new Error(`非法请求路径: ${pathname}`);
  }
  return segments.join('/');
}

export function withPrefix(layout: KeyLayout, key: string): string {
  return layout.prefix + key;
}

export function withoutPrefix(layout: KeyLayout, key: string): string {
  return layout.prefix ? key.slice(layout.prefix.length) : key;
}

/** URL path <-> object key */
export function keyForRequestPath(layout: KeyLayout, pathname: string): string {
  const rel = normalizeRequestPath(pathname);
  if (!rel) throw new Error('空路径');
  return withPrefix(layout, rel);
}

export function requestPathForKey(layout: KeyLayout, key: string): string {
  return '/' + withoutPrefix(layout, key);
}

export function downloadKey(layout: KeyLayout, hash: string): string {
  return keyForRequestPath(layout, requestPathForDownload(hash));
}

export function requestPathForDownload(hash: string): string {
  // 先规整大小写再校验：R2 key 大小写敏感，统一小写才是规范形态，
  // 否则同一个对象的两种 URL 写法会生成两个对象
  assertHash(hash.toLowerCase());
  return `/${DOWNLOAD_PREFIX}${hash.toLowerCase()}`;
}

export function measureKey(layout: KeyLayout, sizeMiB: number): string {
  return keyForRequestPath(layout, requestPathForMeasure(sizeMiB));
}

export function requestPathForMeasure(sizeMiB: number): string {
  assertMeasureSize(sizeMiB);
  return `/${MEASURE_PREFIX}${sizeMiB}`;
}

export function isDownloadKey(layout: KeyLayout, key: string): boolean {
  return withoutPrefix(layout, key).startsWith(DOWNLOAD_PREFIX);
}

export function isMeasureKey(layout: KeyLayout, key: string): boolean {
  return withoutPrefix(layout, key).startsWith(MEASURE_PREFIX);
}

export function hashFromDownloadKey(layout: KeyLayout, key: string): string | undefined {
  const rel = withoutPrefix(layout, key);
  if (!rel.startsWith(DOWNLOAD_PREFIX)) return undefined;
  const hash = rel.slice(DOWNLOAD_PREFIX.length);
  return isHash(hash) ? hash : undefined;
}

const HASH_RE = /^[0-9a-f]{32}$|^[0-9a-f]{40}$/;

export function isHash(hash: string): boolean {
  return HASH_RE.test(hash);
}

export function assertHash(hash: string): void {
  if (!isHash(hash)) throw new Error(`非法 hash: ${hash}`);
}

export function assertMeasureSize(size: number): void {
  if (!Number.isInteger(size) || size < 0) throw new Error(`非法 measure size: ${size}`);
}

/** 原版 `/:size(\d+)` 且 0<=size<=200，穷举即 0..max */
export function measureSizesUpTo(max: number): number[] {
  const out: number[] = [];
  for (let i = 0; i <= max; i++) out.push(i);
  return out;
}

/** 从规范路径推 Content-Disposition 用的文件名（对应原版 nginx ?name= / basename(path)） */
export function basenameOf(path: string): string {
  const clean = path.split('?')[0]!;
  const idx = clean.lastIndexOf('/');
  return idx >= 0 ? clean.slice(idx + 1) : clean;
}
