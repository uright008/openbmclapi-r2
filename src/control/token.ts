import { createHmac } from 'node:crypto';
import { USER_AGENT, type ClusterCredential, type Config } from '../config.js';
import { logger } from '../log.js';
import { retry, sleep } from '../util.js';

const log = logger('token');

interface ChallengeResponse {
  challenge: string;
}
interface TokenResponse {
  token: string;
  ttl: number; // 毫秒
}

/**
 * 主控身份：challenge -> HMAC-SHA256(secret, challenge) -> 短期 Bearer JWT
 * 与上游 token.ts 等价，但把「提前续期」做成按需（进程常驻 24/7，ttl 一般远大于同步周期）
 */
export class TokenManager {
  private token?: string;
  private expiresAt = 0;
  private pending?: Promise<string>;
  private readonly cred: ClusterCredential;

  constructor(
    private readonly cfg: Config,
    cred?: ClusterCredential,
  ) {
    this.cred = cred ?? { id: cfg.clusterId, secret: cfg.clusterSecret };
  }

  async get(): Promise<string> {
    if (this.token && Date.now() < this.expiresAt) return this.token;
    this.pending ??= this.fetch().finally(() => (this.pending = undefined));
    return this.pending;
  }

  invalidate(): void {
    this.token = undefined;
    this.expiresAt = 0;
  }

  private async fetch(): Promise<string> {
    const tag = this.cred.id.slice(0, 6);
    // 多 cluster 错峰启动后仍可能撞上主控限流：429/5xx 按 Retry-After 退避重试，
    // 4xx（密钥错、cluster 不存在）直接抛，不浪费时间。
    const body = await retry(() => this.fetchOnce(), {
      retries: 4,
      label: `token/${tag}`,
      shouldRetry: (e) => isRetryableTokenError(e),
    });
    this.token = body.token;
    // 提前 60s 过期，避免边界
    this.expiresAt = Date.now() + Math.max(body.ttl - 60_000, 60_000);
    log.info(`[${tag}] token ok, ttl=${Math.round(body.ttl / 1000)}s`);
    return body.token;
  }

  private async fetchOnce(): Promise<TokenResponse> {
    const base = this.cfg.control;
    const challengeUrl = new URL('/openbmclapi-agent/challenge', base);
    challengeUrl.searchParams.set('clusterId', this.cred.id);
    const ch = await this.request(challengeUrl);
    const { challenge } = (await ch.json()) as ChallengeResponse;

    const signature = createHmac('sha256', this.cred.secret).update(challenge).digest('hex');
    const res = await this.request(new URL('/openbmclapi-agent/token', base), {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ clusterId: this.cred.id, challenge, signature }),
    });
    return (await res.json()) as TokenResponse;
  }

  /** 带 30s 超时 + 429/5xx 识别的请求。网络层异常包装成可重试错误。 */
  private async request(url: URL, init: RequestInit = {}): Promise<Response> {
    let res: Response;
    try {
      res = await fetch(url, {
        ...init,
        headers: { ...headers(), ...((init.headers as Record<string, string>) ?? {}) },
        signal: AbortSignal.timeout(30_000),
      });
    } catch (e) {
      throw new TokenHttpError(0, `请求失败: ${e instanceof Error ? e.message : String(e)}`);
    }
    if (res.status === 429) {
      await honorRetryAfter(res);
      throw new TokenHttpError(429, `challenge/token 被限流: ${await safeText(res)}`);
    }
    if (res.status >= 500) {
      throw new TokenHttpError(res.status, `主控 5xx: ${await safeText(res)}`);
    }
    if (!res.ok) {
      throw new TokenHttpError(res.status, `token 失败: ${res.status} ${await safeText(res)}`);
    }
    return res;
  }
}

/** HTTP 状态码携带的错误：status=0 表示没到 HTTP 层（DNS/连接/超时），一律可重试 */
export class TokenHttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export function isRetryableTokenError(e: unknown): boolean {
  if (e instanceof TokenHttpError) {
    return e.status === 0 || e.status === 429 || e.status >= 500;
  }
  // 非本模块的网络层异常（fetch failed、ECONNRESET、超时…）：可重试
  const m = e instanceof Error ? `${e.name}: ${e.message}` : String(e);
  return /fetch failed|ECONN|ETIMEDOUT|ENOTFOUND|EAI_AGAIN|socket hang up|timeout|abort|AbortError/i.test(m);
}

async function honorRetryAfter(res: Response): Promise<void> {
  const raw = res.headers.get('retry-after');
  const secs = raw ? Number(raw) : NaN;
  if (Number.isFinite(secs) && secs > 0 && secs <= 300) {
    await sleep(secs * 1000);
  }
}

function headers(): Record<string, string> {
  return { 'user-agent': USER_AGENT, accept: 'application/json' };
}

async function safeText(res: Response): Promise<string> {
  try {
    return (await res.text()).slice(0, 300);
  } catch {
    return '';
  }
}
