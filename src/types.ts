/** 主控 /openbmclapi/files 解码后的单条记录（avro: path,hash,size,mtime） */
export interface FileEntry {
  /** 规范路径，例如 /versions/1.20.1/version.json —— 主控侧的请求路径 */
  path: string;
  /** md5(32) 或 sha1(40) */
  hash: string;
  size: number;
  mtime: number;
}

export interface FileList {
  files: FileEntry[];
}

export interface AgentConfiguration {
  sync: { source: string; concurrency: number };
}

export type HashAlg = 'md5' | 'sha1';

export function hashAlg(hash: string): HashAlg {
  return hash.length === 32 ? 'md5' : 'sha1';
}
