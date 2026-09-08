import avsc from 'avsc';
import { zstdDecompressSync } from 'node:zlib';
import { USER_AGENT, type ClusterCredential, type Config } from '../config.js';
import { logger } from '../log.js';
import type { AgentConfiguration, FileEntry } from '../types.js';
import { TokenManager } from './token.js';

const log = logger('control');

/** 与上游 constants.ts:3-14 完全一致的 avro schema */
export const FileListSchema = avsc.Type.forSchema({
  type: 'array',
  items: {
    name: 'FileListEntry',
    type: 'record',
    fields: [
      { name: 'path', type: 'string' },
      { name: 'hash', type: 'string' },
      { name: 'size', type: 'long' },
      { name: 'mtime', type: 'long' },
    ],
  },
});

export const ZSTD_MAGIC = [0x28, 0xb5, 0x2f, 0xfd];

export function isZstdFrame(buf: Buffer): boolean {
  return buf.length > 4 && ZSTD_MAGIC.every((b, i) => buf[i] === b);
}

/**
 * 实测主控 GET /openbmclapi/files 返回 content-type: application/zstd，
 * 正文是 zstd frame(28 b5 2f fd) 包着 avro 数组。兼容未压缩回退。
 */
export function decodeFileList(buf: Buffer): FileEntry[] {
  const plain = isZstdFrame(buf) ? Buffer.from(zstdDecompressSync(buf)) : buf;
  return FileListSchema.fromBuffer(plain) as FileEntry[];
}

/**
 * 主控 REST（除字节流之外的部分）：files / configuration
 * 对应上游 cluster.ts:151-176
 */
export class ControlClient {
  readonly tokens: TokenManager;

  constructor(
    protected readonly cfg: Config,
    cred?: ClusterCredential,
  ) {
    this.tokens = new TokenManager(cfg, cred);
  }

  get token(): Promise<string> {
    return this.tokens.get();
  }

  protected async request(path: string, init: RequestInit = {}): Promise<Response> {
    const url = new URL(path, this.cfg.control);
    for (let attempt = 0; attempt < 2; attempt++) {
      const res = await fetch(url, {
        ...init,
        headers: {
          'user-agent': USER_AGENT,
          accept: '*/*',
          ...(init.headers as Record<string, string>),
          authorization: `Bearer ${await this.tokens.get()}`,
        },
        redirect: 'follow',
        signal: init.signal ?? AbortSignal.timeout(600_000),
      });
      if ((res.status === 401 || res.status === 403) && attempt === 0) {
        log.debug(`${res.status}，刷新 token 重试`);
        await res.body?.cancel();
        this.tokens.invalidate();
        continue;
      }
      return res;
    }
    throw new Error('unreachable');
  }

  /** 204/304 => null（无变更） */
  async files(lastModified?: number): Promise<FileEntry[]> {
    const search = lastModified === undefined ? '' : `?lastModified=${lastModified}`;
    const res = await this.request(`/openbmclapi/files${search}`);
    if (res.status === 204 || res.status === 304) {
      await res.body?.cancel();
      return [];
    }
    if (!res.ok) {
      throw new Error(`files 失败: ${res.status} ${(await safeText(res)).slice(0, 200)}`);
    }
    const body = Buffer.from(await res.arrayBuffer());
    log.debug(`files: ${body.length} bytes compressed`);
    return [...(await decodeFileList(body))];
  }

  async configuration(): Promise<AgentConfiguration> {
    const res = await this.request('/openbmclapi/configuration');
    if (!res.ok) throw new Error(`configuration 失败: ${res.status} ${(await safeText(res)).slice(0, 200)}`);
    const body = (await res.json()) as AgentConfiguration;
    if (!body?.sync) throw new Error(`configuration 结构异常: ${JSON.stringify(body).slice(0, 200)}`);
    return body;
  }
}

async function safeText(res: Response): Promise<string> {
  try {
    return (await res.text()).slice(0, 300);
  } catch {
    return '';
  }
}
