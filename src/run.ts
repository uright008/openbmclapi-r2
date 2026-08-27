import { ControlClient } from './control/http.js';
import { NodeChannel } from './control/socket.js';
import { type Config } from './config.js';
import { humanBytes, logger } from './log.js';
import { measureKey } from './r2/keys.js';
import { materializeMeasure, measureExpectedLength } from './r2/measure.js';
import { R2Store } from './r2/store.js';
import { runSync } from './sync/sync.js';
import { backoff, msg, sleep } from './util.js';

const log = logger('run');

export interface RunOptions {
  /** 上线前是否自动补齐 measure 对象 */
  measure?: boolean;
  /** 上线前是否强制全量同步一轮 */
  sync?: boolean;
  /** 跳过 port-check（主控探测的是源站，若源站尚未绑定域名可先跳过） */
  skipPortCheck?: boolean;
}

/**
 * 常驻控制面。对照上游 bootstrap.ts，但**没有 listen / express / nginx / 证书**：
 * 对外的 host:port 指向 Cloudflare 上的 R2 custom domain，一个字节都不经过本进程。
 */
export async function runForever(cfg: Config, opts: RunOptions = {}): Promise<void> {
  const store = new R2Store();
  const control = new ControlClient(cfg);
  const channel = new NodeChannel(cfg, () => control.token);
  let stopping = false;

  await control.token;
  log.info('token 就绪');

  if (opts.measure !== false) await ensureMeasure(cfg, store);

  if (opts.sync !== false) {
    await syncWithRetry(cfg);
  }

  await channel.connect();
  if (!opts.skipPortCheck) {
    try {
      await channel.portCheck();
    } catch (e) {
      log.error(`port-check 失败: ${msg(e)}`);
      log.error(
        `主控会访问 ${cfg.publicProto}://${cfg.publicHost}:${cfg.publicPort}/download/<hash>。` +
          `请确认 R2 custom domain 已绑定并能按请求路径命中对象。`,
      );
      throw e;
    }
  } else {
    log.warn('已跳过 port-check');
  }
  await channel.enable();
  log.info(`节点上线：源站 ${cfg.originBase}，本进程只提供控制面（keep-alive 上报 hits=0 bytes=0）`);

  const stop = async (signal: string) => {
    if (stopping) return;
    stopping = true;
    log.info(`收到 ${signal}，下线节点`);
    await channel.disable().catch((e) => log.warn('disable 异常', msg(e)));
    channel.disconnect();
    process.exit(0);
  };
  process.on('SIGINT', () => void stop('SIGINT'));
  process.on('SIGTERM', () => void stop('SIGTERM'));

  let keepaliveFails = 0;
  let busy = false;

  const tickKeepAlive = async () => {
    if (busy || stopping) return;
    busy = true;
    try {
      const ok = await channel.keepAlive({
        time: new Date(),
        // 数据面在 Cloudflare，本进程零字节；按用户要求直接回传 0
        hits: 0,
        bytes: 0,
      });
      if (!ok) throw new Error('主控 ack 为假（可能已被踢）');
      keepaliveFails = 0;
      log.info('keep-alive OK');
    } catch (e) {
      keepaliveFails++;
      log.error(`keep-alive 失败 ${keepaliveFails}/3: ${msg(e)}`);
      if (keepaliveFails >= 3) {
        keepaliveFails = 0;
        try {
          await rereregister(channel);
        } catch (e2) {
          log.error('重新注册失败:', msg(e2));
        }
      }
    } finally {
      busy = false;
    }
  };

  const tickSync = async () => {
    if (busy || stopping) return;
    busy = true;
    try {
      const stats = await runSync(cfg);
      log.info(`周期同步: 新增 ${stats.uploaded} 个 / ${humanBytes(stats.uploadedBytes)}，GC ${stats.gcDeleted}`);
    } catch (e) {
      log.error('周期同步失败:', msg(e));
    } finally {
      busy = false;
    }
  };

  const timers: NodeJS.Timeout[] = [
    setInterval(() => void tickKeepAlive(), cfg.keepaliveIntervalMs),
    setInterval(() => void tickSync(), cfg.checkFileIntervalMs),
  ];
  for (const t of timers) t.unref?.();

  await new Promise<void>((resolve) => {
    const check = setInterval(() => {
      if (stopping) {
        clearInterval(check);
        for (const t of timers) clearInterval(t);
        resolve();
      }
    }, 500);
    check.unref?.();
  });
}

/** 上游是 disable -> connect -> enable，这里保持一致 */
async function rereregister(channel: NodeChannel): Promise<void> {
  try {
    await channel.disable();
  } catch (e) {
    log.warn('disable 失败', msg(e));
  }
  for (let i = 0; i < 5; i++) {
    try {
      await channel.connect();
      await channel.enable();
      log.info('重新注册成功');
      return;
    } catch (e) {
      log.warn(`重新注册失败(${i + 1}/5): ${msg(e)}`);
      await backoff(i, 2000);
    }
  }
  throw new Error('无法重新注册节点');
}

async function syncWithRetry(cfg: Config): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      const stats = await runSync(cfg);
      if (stats.missing > 0 && stats.failed.length > 0) {
        log.warn(`还有 ${stats.missing - stats.uploaded} 个文件没同步上（失败 ${stats.failed.length}），再补一轮`);
        continue;
      }
      return;
    } catch (e) {
      if (attempt >= 4) throw e;
      log.error(`同步失败(${attempt + 1}/5): ${msg(e)}，退避后重试`);
      await backoff(attempt, 3000);
    }
  }
}

/** measure 必须“穷举”存在，否则主控的带宽测量会 404 */
async function ensureMeasure(cfg: Config, store: R2Store): Promise<void> {
  const probes = [0, 1, Math.min(2, cfg.measureMax), cfg.measureMax];
  let missing = 0;
  for (const size of probes) {
    const head = await store.head(store.rel(measureKey(store.layout, size))).catch(() => null);
    if (!head || head.size !== measureExpectedLength(size)) missing++;
  }
  if (missing === 0) {
    log.info(`measure 探针对象齐全（抽查 ${probes.join(',')} MiB）`);
    return;
  }
  log.warn(`measure 缺失/长度不符 ${missing} 个，开始穷举物化（合计约 ${humanBytes(((cfg.measureMax * (cfg.measureMax + 1)) / 2) * 1024 * 1024)}）`);
  const res = await materializeMeasure();
  if (res.failed.length) throw new Error(`measure 物化失败 ${res.failed.length} 个`);
}
