import { createHmac } from 'node:crypto';
import { USER_AGENT, type ClusterCredential, type Config } from '../config.js';
import { logger } from '../log.js';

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
    const base = this.cfg.control;
    const challengeUrl = new URL('/openbmclapi-agent/challenge', base);
    challengeUrl.searchParams.set('clusterId', this.cred.id);
    const ch = await fetch(challengeUrl, { headers: headers(), signal: AbortSignal.timeout(30_000) });
    if (!ch.ok) throw new Error(`challenge 失败: ${ch.status} ${await safeText(ch)}`);
    const { challenge } = (await ch.json()) as ChallengeResponse;

    const signature = createHmac('sha256', this.cred.secret).update(challenge).digest('hex');
    const res = await fetch(new URL('/openbmclapi-agent/token', base), {
      method: 'POST',
      headers: { ...headers(), 'content-type': 'application/json' },
      body: JSON.stringify({ clusterId: this.cred.id, challenge, signature }),
      signal: AbortSignal.timeout(30_000),
    });
    if (!res.ok) throw new Error(`token 失败: ${res.status} ${await safeText(res)}`);
    const body = (await res.json()) as TokenResponse;
    this.token = body.token;
    // 提前 60s 过期，避免边界
    this.expiresAt = Date.now() + Math.max(body.ttl - 60_000, 60_000);
    log.info(`token ok, ttl=${Math.round(body.ttl / 1000)}s`);
    return body.token;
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
