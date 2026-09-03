import { ControlClient } from './control/http.js';
import { NodeChannel } from './control/socket.js';
import { type Config, MIB } from './config.js';
import { humanBytes, logger } from './log.js';
import { MEASURE_PREFIX, measureSizesUpTo } from './r2/keys.js';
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

/**
 * measure 必须“穷举”存在，否则主控的带宽测量会 404。
 * 抽检方式：不做逐 key HEAD 探针，而是按 measure/ 前缀一次 ListObjectsV2 拉回全部对象，
 * 直接用返回的 Size 与 key 隐含的期望长度比对（0..measureMax 一个不落）。
 */
async function ensureMeasure(cfg: Config, store: R2Store): Promise<void> {
  const want = measureSizesUpTo(cfg.measureMax); // 0..max 穷举
  const expectBytes = new Map(want.map((s) => [String(s), measureExpectedLength(s)]));
  const seen = new Map<string, number>(); // 'N' -> 实际字节
  let stray = 0;
  let totalBytes = 0;
  for await (const o of store.list(MEASURE_PREFIX)) {
    const rel = store.rel(o.Key!);
    const n = rel.slice(MEASURE_PREFIX.length);
    const sz = o.Size ?? -1;
    totalBytes += sz;
    if (expectBytes.has(n)) seen.set(n, sz);
    else stray++;
  }
  const missing = want.filter((s) => !seen.has(String(s)));
  const wrongSize = [...seen].filter(([n, sz]) => sz !== expectBytes.get(n));
  if (missing.length === 0 && wrongSize.length === 0) {
    log.info(
      `measure 对象齐全：list 到 ${seen.size}/${want.length} 个（合计 ${humanBytes(totalBytes)}）` +
        (stray ? `，另有 ${stray} 个 0..${cfg.measureMax} 之外的 measure/ 对象` : ''),
    );
    return;
  }
  log.warn(
    `measure 不齐：缺失 ${missing.length} 个、长度不符 ${wrongSize.length} 个` +
      (missing.length ? `（如 measure/${missing.slice(0, 5).join(',measure/')}…）` : '') +
      `，开始穷举物化（合计约 ${humanBytes(((cfg.measureMax * (cfg.measureMax + 1)) / 2) * MIB)}）`,
  );
  const res = await materializeMeasure();
  if (res.failed.length) throw new Error(`measure 物化失败 ${res.failed.length} 个`);
}
