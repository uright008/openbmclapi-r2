import { ControlClient } from './control/http.js';
import { isRateLimitError, NodeChannel } from './control/socket.js';
import { type ClusterCredential, selectOnlineClusters, type Config, MIB } from './config.js';
import { humanBytes, logger } from './log.js';
import { MEASURE_PREFIX, measureSizesUpTo } from './r2/keys.js';
import { materializeMeasure, measureExpectedLength } from './r2/measure.js';
import { R2Store } from './r2/store.js';
import { runSync } from './sync/sync.js';
import { backoff, msg, retry, Semaphore, sleep } from './util.js';

const log = logger('run');

export interface RunOptions {
  /** 上线前是否自动补齐 measure 对象 */
  measure?: boolean;
  /** 上线前是否强制全量同步一轮 */
  sync?: boolean;
  /** 跳过 port-check（主控探测的是源站，若源站尚未绑定域名可先跳过） */
  skipPortCheck?: boolean;
  /** 只用其中一部分身份（默认全部）。--clusters=N 取前 N 个 */
  clusters?: ClusterCredential[];
}

interface Worker {
  tag: string;
  control: ControlClient;
  channel: NodeChannel;
  online: boolean;
  /** 连续心跳失败 */
  fails: number;
  /** 连续注册轮失败（退避用） */
  rounds: number;
}

/**
 * 常驻控制面。对照上游 bootstrap.ts，但**没有 listen / express / nginx / 证书**：
 * 对外的 host:port 指向 Cloudflare 上的 R2 custom domain，一个字节都不经过本进程。
 */
export async function runForever(cfg: Config, opts: RunOptions = {}): Promise<void> {
  const store = new R2Store();
  // 身份子集：CLI --clusters 显式优先；否则按 CLUSTER_ONLINE_COUNT 随机抽（不填=全上）
  const creds = opts.clusters ?? selectOnlineClusters(cfg.clusters, cfg.onlineCount);
  if (creds.length === 0) throw new Error('没有可用 cluster（CLUSTERS 为空？）');
  if (creds.length < cfg.clusters.length) {
    log.info(`选择性上线：${creds.length}/${cfg.clusters.length} [${creds.map((c) => c.id.slice(0, 6)).join(', ')}]`);
  }
  const workers: Worker[] = creds.map((c) => {
    const control = new ControlClient(cfg, c);
    const tag = c.id.slice(0, 6);
    return {
      tag,
      control,
      channel: new NodeChannel(cfg, () => control.token, tag),
      online: false,
      fails: 0,
      rounds: 0,
    };
  });
  let stopping = false;
  const isStopping = () => stopping;

  if (opts.measure !== false) await ensureMeasure(cfg, store);

  if (opts.sync !== false) {
    if (creds.length > 1) {
      log.info(`多 cluster 模式：${creds.length} 个身份共用同一份 R2 数据与源站，清单同步只跑一次`);
    }
    await syncWithRetry(cfg);
  }

  // 注册类操作限流：port-check/enable 是主控真机探测，不能 burst
  const opSem = new Semaphore(cfg.opConcurrency);
  // 错峰启动：每个 worker 是独立 supervision 循环，自己的失败只退避重试自己，
  // 绝不抛出来连累其它 cluster，也绝不因为别人卡住而被堵住。
  const loops = workers.map((w, i) => (async () => {
    if (i > 0) await sleep(cfg.startStaggerMs * i);
    if (!isStopping()) await supervise(cfg, w, opts, opSem, isStopping);
  })());

  let syncBusy = false;
  const syncTimer = setInterval(
    () =>
      void (async () => {
        if (syncBusy || stopping) return;
        syncBusy = true;
        try {
          const stats = await runSync(cfg);
          log.info(`周期同步: 新增 ${stats.uploaded} 个 / ${humanBytes(stats.uploadedBytes)}，GC ${stats.gcDeleted}`);
        } catch (e) {
          log.error('周期同步失败:', msg(e));
        } finally {
          syncBusy = false;
        }
      })(),
    cfg.checkFileIntervalMs,
  );
  syncTimer.unref?.();

  const stop = async (signal: string) => {
    if (stopping) return;
    stopping = true;
    log.info(`收到 ${signal}，下线 ${workers.length} 个节点`);
    // best-effort 且有时限：主控挂了也不能卡着不退出
    await Promise.race([
      Promise.allSettled(workers.filter((w) => w.online).map((w) => w.channel.disable())),
      sleep(15_000),
    ]);
    for (const w of workers) {
      try {
        w.channel.disconnect();
      } catch {
        /* 忽略 */
      }
      w.online = false;
    }
    clearInterval(syncTimer);
    process.exit(0);
  };
  process.on('SIGINT', () => void stop('SIGINT'));
  process.on('SIGTERM', () => void stop('SIGTERM'));

  await Promise.all(loops);
}

/**
 * 单个 cluster 的 supervision 循环：connect → port-check → enable → 心跳。
 * 任何一步失败都只退避重试自己，永远不抛到外面。
 */
async function supervise(
  cfg: Config,
  w: Worker,
  opts: RunOptions,
  opSem: Semaphore,
  isStopping: () => boolean,
): Promise<void> {
  while (!isStopping()) {
    try {
      await w.control.token; // 身份预热（含 429/5xx 内部重试）
      try {
        await w.channel.connect();
      } catch (e) {
        try {
          w.channel.disconnect();
        } catch {
          /* 忽略 */
        }
        throw e;
      }
      if (!opts.skipPortCheck) {
        try {
          // 并发 port-check 允许打出去：撞上 429 只退避重试，不算失败
          await opSem.run(() =>
            retry(() => w.channel.portCheck(), {
              retries: 6,
              label: `port-check/${w.tag}`,
              shouldRetry: (e) => isRateLimitError(e),
            }),
          );
        } catch (e) {
          throw new Error(
            `port-check 失败: ${msg(e)}；主控会访问 ` +
              `${cfg.publicProto}://${cfg.publicHost}:${cfg.publicPort}/download/<hash>，` +
              `请确认 R2 custom domain 已绑定并能按请求路径命中对象`,
          );
        }
      } else {
        log.warn(`[${w.tag}] 已跳过 port-check`);
      }
      await opSem.run(() =>
        retry(() => w.channel.enable(), {
          retries: 6,
          label: `enable/${w.tag}`,
          shouldRetry: (e) => isRateLimitError(e),
        }),
      );
      w.online = true;
      w.rounds = 0;
      log.info(`[${w.tag}] 在线，心跳间隔 ${cfg.keepaliveIntervalMs}ms`);
      await heartbeatLoop(cfg, w, isStopping);
      // heartbeatLoop 只在“需要回注册轮”或 stopping 时返回
    } catch (e) {
      if (isStopping()) return;
      w.online = false;
      w.rounds++;
      log.error(`[${w.tag}] 注册轮失败(${w.rounds})，退避后只重试自己: ${msg(e)}`);
      try {
        w.channel.disconnect();
      } catch {
        /* 忽略 */
      }
      await backoff(Math.min(w.rounds, 6), 5000, 120_000);
    }
  }
}

async function heartbeatLoop(cfg: Config, w: Worker, isStopping: () => boolean): Promise<void> {
  for (;;) {
    if (await sleepOrStopped(cfg.keepaliveIntervalMs, isStopping)) return;

    // 两类失败必须分开处理（对齐上游 keepalive.ts）：
    //  - 回执为假 = 被主控踢下线，是确定事件，立刻回注册（上游同样立刻 restart）。
    //    之前把它当成"第 N/3 次失败"，每次踢线都白等两个心跳周期（实测 22/22 组都是
    //    连续 3 次假回执后才回注册，容忍一次都没救回来过）。
    //  - 抛异常 = 网络/超时，可能自愈，连续 3 次才回注册。
    let kicked = false;
    try {
      // 回执为服务端日期，falsy = kicked by server
      const date = await w.channel.keepAlive({ time: new Date(), hits: 0, bytes: 0 });
      if (date) {
        w.fails = 0;
        log.info(`[${w.tag}] keep-alive OK`);
        continue;
      }
      kicked = true;
    } catch (e) {
      if (isStopping()) return;
      w.fails++;
      log.error(`[${w.tag}] keep-alive 异常 ${w.fails}/3: ${msg(e)}`);
      if (w.fails < 3) continue;
    }
    if (isStopping()) return;

    // 回注册轮：supervise 会重新 connect → port-check → enable。
    // 不走 backoff：被踢不是本地错误，退避只会延长离线时间。
    w.fails = 0;
    w.online = false;
    log.warn(
      kicked
        ? `[${w.tag}] 被主控踢下线（keep-alive 回执为假），立即回注册轮`
        : `[${w.tag}] 心跳连续异常 3/3，回注册轮`,
    );
    try {
      await w.channel.disable();
    } catch (e2) {
      log.warn(`[${w.tag}] disable 失败`, msg(e2));
    }
    try {
      w.channel.disconnect();
    } catch {
      /* 忽略 */
    }
    return;
  }
}

/** 可被 stopping 提前打断的 sleep：退出时不用干等一个完整心跳周期 */
function sleepOrStopped(ms: number, isStopping: () => boolean): Promise<boolean> {
  return new Promise((resolve) => {
    const t0 = Date.now();
    const t = setInterval(() => {
      if (isStopping() || Date.now() - t0 >= ms) {
        clearInterval(t);
        resolve(isStopping());
      }
    }, 250);
    t.unref?.();
  });
}

export interface PreflightResult {
  tag: string;
  id: string;
  ok: boolean;
  detail: string;
}

/**
 * 上线前探路：token → connect → port-check，全程不 enable、不 sync、不写任何东西。
 * 用来安全地验证“第 N 个 cluster 会不会炸”：
 *   preflight --clusters=3  →  再 run --clusters=3  →  没问题再往上加。
 */
export async function preflightOrigin(
  cfg: Config,
  opts: { clusters?: ClusterCredential[]; count?: number; skipPortCheck?: boolean } = {},
): Promise<PreflightResult[]> {
  // 与 run 一致的选择逻辑：显式 clusters 优先，否则 count 取前 N，再否则按 ONLINE_COUNT 随机
  const base = opts.clusters ?? cfg.clusters;
  const creds = opts.clusters ? base : opts.count ? base.slice(0, opts.count) : selectOnlineClusters(base, cfg.onlineCount);
  const results: PreflightResult[] = [];
  if (creds.length < cfg.clusters.length) {
    log.info(`选择性探路：${creds.length}/${cfg.clusters.length} [${creds.map((c) => c.id.slice(0, 6)).join(', ')}]`);
  }
  for (const [i, c] of creds.entries()) {
    const tag = c.id.slice(0, 6);
    if (i > 0) await sleep(cfg.startStaggerMs);
    const control = new ControlClient(cfg, c);
    const channel = new NodeChannel(cfg, () => control.token, tag);
    try {
      await control.token;
      await channel.connect();
      if (!opts.skipPortCheck) await channel.portCheck();
      results.push({
        tag,
        id: c.id,
        ok: true,
        detail: opts.skipPortCheck ? 'token+connect OK（跳过 port-check）' : 'token+connect+port-check OK',
      });
    } catch (e) {
      results.push({ tag, id: c.id, ok: false, detail: msg(e) });
    } finally {
      try {
        channel.disconnect();
      } catch {
        /* 忽略 */
      }
    }
  }
  return results;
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
