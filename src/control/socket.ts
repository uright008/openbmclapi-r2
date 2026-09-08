import { connect, type Socket } from 'socket.io-client';
import { AGENT_PROTOCOL_VERSION, USER_AGENT, type Config } from '../config.js';
import { logger } from '../log.js';
import { backoff, msg } from '../util.js';

const log = logger('socket');

export interface NodeInfo {
  host: string;
  port: number;
  version: string;
  byoc: boolean;
  noFastEnable: boolean;
  flavor: { runtime: string; storage: string };
}

export interface KeepAlivePayload {
  time: Date;
  hits: number;
  bytes: number;
}

type Ack = [unknown, unknown];

function unwrap(res: unknown, what: string): unknown {
  if (Array.isArray(res)) {
    const [err, data] = res as Ack;
    if (err) {
      const m = typeof err === 'object' && err && 'message' in err ? String((err as { message: unknown }).message) : JSON.stringify(err);
      throw new Error(`${what} 被主控拒绝: ${m}`);
    }
    return data;
  }
  return res;
}

/**
 * 限流识别：HTTP 429 / "Too many requests" / "rate limit" / 限流字样。
 * 认出来就只退避、不重建连接（连接没坏，只是服务端让慢点）。
 */
export function isRateLimitError(e: unknown): boolean {
  const m = e instanceof Error ? `${e.name}: ${e.message}` : String(e);
  return /429|too many requests|rate.?limit|slow down|too fast|限流/i.test(m);
}

/**
 * 与主控的 socket.io 控制通道（上游 cluster.ts:420-619）。
 * 这里只保留控制面事件——没有任何文件字节经过它。
 */
export class NodeChannel {
  private socket?: Socket;
  private connecting?: Promise<void>;

  constructor(
    private readonly cfg: Config,
    private readonly getToken: () => Promise<string>,
    /** 多 cluster 共用一个进程时，用来区分日志（传 cluster id 前几位） */
    private readonly label = '',
  ) {}

  private tag(): string {
    return this.label ? `[${this.label}] ` : '';
  }

  get info(): NodeInfo {
    return {
      host: this.cfg.publicHost,
      port: this.cfg.publicPort,
      version: AGENT_PROTOCOL_VERSION,
      byoc: this.cfg.byoc,
      noFastEnable: this.cfg.noFastEnable,
      flavor: this.cfg.flavor,
    };
  }

  get connected(): boolean {
    return Boolean(this.socket?.connected);
  }

  async connect(): Promise<void> {
    if (this.socket?.connected) return;
    if (this.connecting) return this.connecting;
    this.connecting = new Promise<void>((resolve, reject) => {
      const socket = connect(this.cfg.control, {
        transports: ['websocket'],
        // 默认复用同一 URL 的传输层；CLUSTER_SOCKET_FORCE_NEW=true 则每身份独立 TCP
        forceNew: this.cfg.socketForceNew,
        auth: (cb) => {
          this.getToken()
            .then((token) => cb({ token }))
            .catch(() => cb({}));
        },
        reconnection: true,
        reconnectionAttempts: Infinity,
        timeout: 20_000,
        autoConnect: true,
      });
      this.socket = socket;
      const timer = setTimeout(() => {
        // 超时后把这个半吊子连接拆掉：否则它留在后台反复重连，
        // 下一次 connect() 又建一条新的，连接越积越多。
        try {
          socket.disconnect();
        } catch {
          /* 忽略 */
        }
        if (this.socket === socket) this.socket = undefined;
        reject(new Error('socket.io 连接超时'));
      }, 30_000);
      socket.on('connect', () => {
        clearTimeout(timer);
        log.info(`${this.tag()}已连接主控 ${this.cfg.control} (sid=${socket.id})`);
        resolve();
      });
      socket.on('connect_error', (e) => {
        log.debug('connect_error', e.message);
      });
      socket.on('disconnect', (reason) => {
        log.warn(`${this.tag()}与主控断开: ${reason}`);
      });
      socket.on('message', (m: unknown) => log.info('主控消息:', typeof m === 'string' ? m : JSON.stringify(m)));
      socket.on('warden-error', (d: unknown) => log.warn('主控巡检异常回报:', JSON.stringify(d)));
      socket.io.on('reconnect', (attempt: number) => log.info(`${this.tag()}第 ${attempt} 次重连成功`));
    }).finally(() => (this.connecting = undefined));
    return this.connecting;
  }

  /** 主控反向探测我们的源站（此时打的是 Cloudflare，不是本进程） */
  async portCheck(): Promise<void> {
    const res = await this.emitAck('port-check', this.info, 60_000);
    if (res !== true) throw new Error('port-check 未通过');
    log.info(`${this.tag()}port-check 通过: ${this.cfg.publicProto}://${this.info.host}:${this.info.port}`);
  }

  async enable(): Promise<void> {
    const res = await this.emitAck('enable', this.info, 300_000);
    if (res !== true) throw new Error(`enable 返回 ${JSON.stringify(res)}`);
    log.info(`${this.tag()}节点已上线（enable）`);
  }

  async disable(): Promise<void> {
    try {
      await this.emitAck('disable', null, 30_000);
      log.info(`${this.tag()}节点已下线（disable）`);
    } catch (e) {
      log.warn(`${this.tag()}disable 失败`, msg(e));
    }
  }

  /**
   * 对齐上游 keepalive.ts：回执第二元是服务端日期，falsy = kicked by server。
   * 调用方看到 falsy 必须走重注册（disable → connect → enable），不能当成功。
   */
  async keepAlive(payload: KeepAlivePayload): Promise<unknown> {
    const res = await this.emitAck('keep-alive', payload, 20_000);
    log.debug(`${this.tag()}keep-alive 回执: ${JSON.stringify(res)}`);
    return res;
  }

  /** 非 BYOC 时向主控领 *.openbmclapi.933.moe 证书（本方案用不到，保留兼容性） */
  async requestCert(): Promise<{ cert: string; key: string }> {
    const res = (await this.emitAck('request-cert', undefined, 60_000)) as { cert: string; key: string };
    return res;
  }

  disconnect(): void {
    this.socket?.disconnect();
    this.socket = undefined;
  }

  private async emitAck(event: string, payload: unknown, timeoutMs: number): Promise<unknown> {
    if (!this.socket) throw new Error('未连接主控');
    let attempt = 0;
    for (;;) {
      try {
        const res = await this.socket.timeout(timeoutMs).emitWithAck(event, payload);
        return unwrap(res, event);
      } catch (e) {
        if (attempt >= 2) throw new Error(`${event} 失败: ${msg(e)}`);
        attempt++;
        if (isRateLimitError(e)) {
          // 被限流：连接没坏，别重建，只退避等服务端消气
          log.warn(`${this.tag()}${event} 被限流，退避后重试(${attempt}/3)`);
          await backoff(attempt + 2, 1000);
          continue;
        }
        log.warn(`${event} 失败(${msg(e)})，${attempt}/3 重试`);
        await backoff(attempt, 1000);
        await this.reconnect();
      }
    }
  }

  private async reconnect(): Promise<void> {
    this.socket?.disconnect();
    this.socket = undefined;
    await this.connect();
  }

  get userAgent(): string {
    return USER_AGENT;
  }
}
