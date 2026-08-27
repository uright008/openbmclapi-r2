/** 对齐上游 nginx/mime.types 的关键子集；未命中一律 application/octet-stream */
const MAP: Record<string, string> = {
  json: 'application/json',
  txt: 'text/plain',
  png: 'image/png',
  jpg: 'image/jpeg',
  jpeg: 'image/jpeg',
  gif: 'image/gif',
  webp: 'image/webp',
  ico: 'image/x-icon',
  svg: 'image/svg+xml',
  cfg: 'text/plain',
  xml: 'text/xml',
  js: 'application/javascript',
  h: 'text/plain',
  lua: 'text/plain',
  md: 'text/markdown',
  so: 'application/octet-stream',
  dll: 'application/octet-stream',
  dylib: 'application/octet-stream',
  exe: 'application/octet-stream',
  zfz: 'application/zip',
  zip: 'application/zip',
  jar: 'application/java-archive',
  litemod: 'application/zip',
  war: 'application/java-archive',
  gz: 'application/gzip',
  tgz: 'application/gzip',
};

export function contentTypeFor(path: string): string {
  const clean = path.split('?')[0]!;
  const base = clean.slice(clean.lastIndexOf('/') + 1);
  const dot = base.lastIndexOf('.');
  if (dot < 0) return 'application/octet-stream';
  return MAP[base.slice(dot + 1).toLowerCase()] ?? 'application/octet-stream';
}

export function dispositionFor(filename: string): string {
  return `attachment; filename="${encodeURIComponent(filename)}"`;
}
