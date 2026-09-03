import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';
import { USER_AGENT, type Config } from '../config.js';
import { logger } from '../log.js';
import type { HashAlg } from '../types.js';

const log = logger('control');

export interface StreamResult {
  body: Readable;
  status: number;
  contentLength?: number;
  contentType?: string;
  finalUrl: string;
  /** 完整重定向链（含起点），失败时用于 /openbmclapi/report */
  redirectUrls: string[];
}

/**
 * 只给主控域带 Bearer，重定向到别的节点时必须剥掉，否则等于把 cluster 凭据泄露给陌生节点。
 * 上游用白名单实现（cluster.ts:49,102-124），这里等价。
 */
export function urlNeedsAuth(url: URL, cfg: Config): boolean {
  return url.hostname === new URL(cfg.control).hostname;
}

/**
 * 主控 HTTP 侧的字节获取：
 *  - 规范路径（清单里的 path）：主控 302 -> 某个已有节点 -> 字节（这就是原版的 P2P 式同步）
 *  - /openbmclapi/download/<hash>?noopen=1：按 hash 取
 */
export class ControlDownloader {
  private tokenProvider: () => Promise<string>;

  constructor(
    private readonly cfg: Config,
    tokenProvider: () => Promise<string>,
  ) {
    this.tokenProvider = tokenProvider;
  }

  async open(pathOrUrl: string, timeoutMs = 600_000): Promise<StreamResult> {
    const start = new URL(pathOrUrl, this.cfg.control);
    const redirectUrls = [start.toString()];
    let current = start;

    for (let hop = 0; hop <= 8; hop++) {
      const headers: Record<string, string> = { 'user-agent': USER_AGENT, accept: '*/*' };
      if (urlNeedsAuth(current, this.cfg)) {
        headers.authorization = `Bearer ${await this.tokenProvider()}`;
      }
      const res = await fetch(current, {
        headers,
        redirect: 'manual',
        signal: AbortSignal.timeout(timeoutMs),
      });
      if ([301, 302, 303, 307, 308].includes(res.status)) {
        const loc = res.headers.get('location');
        await res.body?.cancel().catch(() => undefined);
        if (!loc || hop === 8) throw Object.assign(new Error('重定向失败或次数过多'), { redirectUrls });
        current = new URL(loc, current);
        redirectUrls.push(current.toString());
        continue;
      }
      if (!res.ok || !res.body) {
        const text = res.body ? (await res.text()).slice(0, 200) : '';
        await res.body?.cancel().catch(() => undefined);
        throw Object.assign(new Error(`GET ${pathOrUrl} -> ${res.status} ${text}`), {
          status: res.status,
          redirectUrls,
        });
      }
      const cl = res.headers.get('content-length');
      const webBody = res.body as import('stream/web').ReadableStream;
      // Node 的 Readable.fromWeb 在创建时就 getReader() 锁定底层流，且一旦锁定就
      // 永远无法解锁（读完 / destroy / cancel 都不行）。若主控返回的 body 已被锁定
      // （网络异常、连接被复用等），fromWeb 会同步抛 "Invalid state: ReadableStream is locked"。
      // 显式检查 + 容错，syncOne 的重试会重新 fetch 一个新连接。
      if (webBody.locked) {
        await webBody.cancel().catch(() => undefined);
        throw Object.assign(new Error(`主控返回的 body 已被锁定（${res.status} ${current}），丢弃该响应`), {
          status: res.status,
          redirectUrls,
        });
      }
      let body: Readable;
      try {
        body = Readable.fromWeb(webBody);
      } catch (e) {
        await webBody.cancel().catch(() => undefined);
        throw Object.assign(new Error(`包装主控 body 失败: ${(e as Error)?.message ?? String(e)}（${res.status} ${current}）`), {
          status: res.status,
          redirectUrls,
        });
      }
      // 兜底 error 监听：网络断时 undici 底层流的错误会转发到这个 Readable。
      // 若此刻没有人在 for-await 读它（分片并发等待中、或已被 destroy），无监听器的
      // 'error' 事件会直接炸掉整个进程（Unhandled 'error' event）。noop 不吞错——
      // for-await 依然能捕获错误走 abort/重试，只是不会 unhandled 崩溃。
      body.on('error', () => undefined);
      return {
        body,
        status: res.status,
        contentLength: cl ? Number(cl) : undefined,
        contentType: res.headers.get('content-type') ?? undefined,
        finalUrl: res.url || current.toString(),
        redirectUrls,
      };
    }
    throw new Error('unreachable');
  }

  async openByPath(path: string): Promise<StreamResult> {
    return this.open(path);
  }

  async openByHash(hash: string): Promise<StreamResult> {
    return this.open(`/openbmclapi/download/${hash}?noopen=1`);
  }

  /** 上游 cluster.ts:242-251：下载失败时把重定向链上报主控 */
  async report(urls: string[], error: unknown): Promise<void> {
    const message = error instanceof Error ? error.message : String(error);
    try {
      const token = await this.tokenProvider();
      const res = await fetch(new URL('/openbmclapi/report', this.cfg.control), {
        method: 'POST',
        headers: { 'user-agent': USER_AGENT, 'content-type': 'application/json', authorization: `Bearer ${token}` },
        body: JSON.stringify({ urls, error: JSON.stringify({ message }) }),
        signal: AbortSignal.timeout(30_000),
      });
      await res.body?.cancel();
      if (!res.ok) log.warn(`report 未被接受: ${res.status}`);
    } catch (e) {
      log.warn('report 失败', (e as Error).message);
    }
  }
}

export function hasher(alg: HashAlg): { update(chunk: Uint8Array): void; hex(): string } {
  const h = createHash(alg);
  return {
    update: (chunk) => void h.update(chunk),
    hex: () => h.digest('hex'),
  };
}
