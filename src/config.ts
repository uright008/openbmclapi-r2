import { readFileSync } from 'node:fs';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { config as loadDotenv } from 'dotenv';

if (existsSync(resolve(process.cwd(), '.env'))) {
  loadDotenv({ path: resolve(process.cwd(), '.env') });
}

/** 本实现自己的版本 */
export const VERSION = '0.1.0';
/**
 * 与主控对话时声明的协议版本。主控会校验 UA 里的 semver，低于门槛直接 400
 * `BMCLAPI_AGENT_TOO_OLD`（实测 1.12.0/1.14.0/2.0.0 均可，`latest`/`Mozilla/5.0` 被拒）。
 * 我们实现的是 openbmclapi 1.14.0 的协议，因此默认声称 1.14.0，
 * 同时用 flavor 暴露真实身份，便于主控侧识别。
 */
export const AGENT_PROTOCOL_VERSION = process.env.AGENT_VERSION ?? '1.14.0';
export const AGENT_UA_PRODUCT = process.env.AGENT_UA_PRODUCT ?? 'openbmclapi-cluster';
export const USER_AGENT = `${AGENT_UA_PRODUCT}/${AGENT_PROTOCOL_VERSION}`;

/** 原版 measure 路由硬上限：size > 200 -> 400（measure.route.ts:14） */
export const MEASURE_PROTOCOL_MAX = 200;
export const MIB = 1024 * 1024;

function str(name: string, def?: string): string | undefined {
  const v = process.env[name];
  if (v === undefined || v === '') return def;
  return v;
}

function required(name: string): string {
  const v = str(name);
  if (!v) throw new Error(`缺少环境变量 ${name}`);
  return v;
}

function num(name: string, def: number): number {
  const v = str(name);
  if (v === undefined) return def;
  const n = Number(v);
  if (!Number.isFinite(n)) throw new Error(`环境变量 ${name} 不是数字: ${v}`);
  return n;
}

function bool(name: string, def: boolean): boolean {
  const v = str(name);
  if (v === undefined) return def;
  return /^(1|true|yes|on)$/i.test(v);
}

function noProxyFromEnv(): string | undefined {
  return str('NO_PROXY') ?? str('no_proxy');
}

export interface ClusterCredential {
  id: string;
  secret: string;
}

/**
 * 本次上线用哪些身份（纯函数，可单测）：
 *  - count 未设置 → 全部；
 *  - count >= 总数 → 全部；
 *  - 否则随机抽 count 个（Fisher-Yates 部分洗牌，rand 可注入以便测试）。
 * 每次启动抽一次，抽到谁日志里会打印 tag。
 */
export function selectOnlineClusters(
  clusters: ClusterCredential[],
  count: number | undefined,
  rand: () => number = Math.random,
): ClusterCredential[] {
  if (count === undefined || count >= clusters.length) return [...clusters];
  const idx = clusters.map((_, i) => i);
  for (let i = 0; i < count; i++) {
    const j = i + Math.floor(rand() * (idx.length - i));
    [idx[i], idx[j]] = [idx[j]!, idx[i]!];
  }
  return idx.slice(0, count).map((i) => clusters[i]!);
}

const envVal = (env: NodeJS.ProcessEnv, name: string): string | undefined => {
  const v = env[name];
  if (v === undefined || v === '') return undefined;
  return v;
};

/**
 * 多 cluster 凭证解析（纯函数，可单元测试）：
 *  1. `CLUSTERS='[{"id":"...","secret":"..."}, ...]'`（10 个 cluster 时用这个最省事）；
 *  2. 否则传统单组 `CLUSTER_ID` + `CLUSTER_SECRET`，外加可选的编号扩展
 *     `CLUSTER_ID_2`/`CLUSTER_SECRET_2` … `CLUSTER_ID_N`/`CLUSTER_SECRET_N`。
 * id 重复大概率是复制粘贴手误，直接报错。
 */
export function parseClusters(env: NodeJS.ProcessEnv): ClusterCredential[] {
  const json = (env.CLUSTERS ?? '').trim();
  if (json) {
    let arr: unknown;
    try {
      arr = JSON.parse(json);
    } catch {
      throw new Error('CLUSTERS 不是合法 JSON，应为 [{"id":"...","secret":"..."}]');
    }
    if (!Array.isArray(arr) || arr.length === 0) {
      throw new Error('CLUSTERS 必须是至少含 1 个 {id, secret} 的数组');
    }
    const out = arr.map((c, i) => {
      const id = typeof c === 'object' && c !== null ? (c as { id?: unknown }).id : undefined;
      const secret = typeof c === 'object' && c !== null ? (c as { secret?: unknown }).secret : undefined;
      if (typeof id !== 'string' || !id.trim()) throw new Error(`CLUSTERS[${i}].id 缺失`);
      if (typeof secret !== 'string' || !secret.trim()) throw new Error(`CLUSTERS[${i}].secret 缺失`);
      return { id: id.trim(), secret: secret.trim() };
    });
    assertUnique(out);
    return out;
  }
  const out: ClusterCredential[] = [];
  const take = (id: string | undefined, secret: string | undefined, label: string): boolean => {
    if (id === undefined && secret === undefined) return false;
    if (!id || !secret) throw new Error(`${label} 必须成对出现（id 和 secret 缺一不可）`);
    out.push({ id, secret });
    return true;
  };
  take(envVal(env, 'CLUSTER_ID'), envVal(env, 'CLUSTER_SECRET'), 'CLUSTER_ID/CLUSTER_SECRET');
  for (let i = 2; ; i++) {
    if (!take(envVal(env, `CLUSTER_ID_${i}`), envVal(env, `CLUSTER_SECRET_${i}`), `CLUSTER_ID_${i}/CLUSTER_SECRET_${i}`)) {
      break;
    }
  }
  if (out.length === 0) throw new Error('缺少环境变量 CLUSTER_ID（多 cluster 请用 CLUSTERS JSON 数组）');
  assertUnique(out);
  return out;
}

function assertUnique(out: ClusterCredential[]): void {
  const seen = new Set<string>();
  for (const c of out) {
    if (seen.has(c.id)) throw new Error(`cluster ${c.id} 重复配置`);
    seen.add(c.id);
  }
}

/** CLUSTER_ONLINE_COUNT：本次随机上线几个。不填=全上；填了必须>=1 的整数 */
function parseOnlineCount(): number | undefined {
  const v = str('CLUSTER_ONLINE_COUNT');
  if (v === undefined) return undefined;
  const n = Number(v);
  if (!Number.isInteger(n) || n < 1) throw new Error(`环境变量 CLUSTER_ONLINE_COUNT 非法: ${v}（必须是 >=1 的整数）`);
  return n;
}

/**
 * 剥掉 endpoint 上多余的 path/query，S3 client 只接受 scheme://host
 */
function normalizeEndpoint(raw: string): string {
  const u = new URL(raw);
  return `${u.protocol}//${u.host}`;
}

export interface Config {
  // ---- 控制面（与上游 openbmclapi 同名，便于对照） ----
  /**
   * 多 cluster 共用一个上线：同一份 R2 数据 + 同一个源站 origin，
   * 控制面按每个 credential 各自连 socket、各做 keep-alive/enable。
   * 文件清单是主控全局的，与 cluster 无关，所以同步只跑一次。
   */
  clusters: ClusterCredential[];
  /** = clusters[0]，所有单身份代码路径（sync/verify/inspect 取清单）继续用它 */
  clusterId: string;
  clusterSecret: string;
  /** 主控基址 */
  control: string;
  /** 上报给主控的对外 host / port（数据面 = Cloudflare 上的源站，不是本进程） */
  publicHost: string;
  publicPort: number;
  publicProto: 'http' | 'https';
  byoc: boolean;
  noFastEnable: boolean;
  flavor: { runtime: string; storage: string };

  // ---- R2 ----
  r2Endpoint: string;
  r2AccessKey: string;
  r2SecretKey: string;
  r2Bucket: string;
  /** 对象 key 前缀（'' 表示根） */
  r2Prefix: string;
  /** 对外源站基址，用于自检 */
  originBase: string;
  /** Node 直连 R2 时通常需要绕过本地代理 */
  r2NoProxy: string | undefined;

  // ---- measure 物化 ----
  measureMax: number;
  measureJobs: number;
  measurePartMiB: number;
  measureContentType: string;
  /**
   * copy = 只真实上传一个 200MiB 源对象，其余尺寸用服务端 UploadPartCopy(range) 拼；
   * upload = 逐个真实上传（兜底，合计 20100 MiB 上行）。
   */
  measureMode: 'copy' | 'upload';
  /** 源对象 key。它在源站上是可公网读到的（内容就是填充物），故放到点开头目录并标 private */
  measureSourceKey: string;
  /** 写完抽样回读头尾 1KiB 校验 pattern */
  measureVerify: boolean;
  /**
   * measure 正文默认 no-store：
   *  - 避免 Cloudflare 边缘缓存 19.6GiB 填充物；
   *  - 保证主控量到的是「边缘->探测机」的真实吞吐，而不是被缓存放大。
   */
  measureCacheControl: string;
  /** 正式文件按内容寻址，可长缓存 */
  downloadCacheControl: string;

  // ---- 同步 ----
  syncConcurrency: number | undefined;
  /** 单文件内存直传阈值，超过则流式 multipart */
  syncBufferLimitMiB: number;
  /** 大文件分片并发上传数 */
  uploadParallelParts: number;
  requestTimeoutMs: number;
  socketTimeoutMs: number;
  syncRetries: number;
  stateDir: string;
  /** 允许“清单里没拉全”也上线（默认 false，保持原版语义） */
  allowPartialEnable: boolean;

  // ---- 计数回填：数据面完全不在本进程，hits/bytes 一律回 0 ----
  keepaliveZeroCounters: true;

  // ---- 多 cluster 并发保护 ----
  /**
   * 注册类操作（port-check/enable）最大并发。实测并发打出去没问题，
   * 撞上 429 会自动退避重试，所以这里只做粗粒度兜底，默认 5。
   */
  opConcurrency: number;
  /** 多 cluster 启动间隔（毫秒）。默认 1s：基本并发，只为日志有序 */
  startStaggerMs: number;
  /** 本次随机上线几个（CLUSTER_ONLINE_COUNT）。不填 = 全上 */
  onlineCount: number | undefined;
  /**
   * 每个 cluster 独立物理连接（CLUSTER_SOCKET_FORCE_NEW，默认 true 常驻）。
   * 同一个 origin 上 3 个及以上身份时，复用传输层会被主控整条连接判踢（实测），
   * 所以多身份下必须每身份一条独立 TCP；设为 false 可回到复用行为。
   */
  socketForceNew: boolean;

  // ---- 其它 ----
  logLevel: string;
  dryRun: boolean;
  keepaliveIntervalMs: number;
  checkFileIntervalMs: number;
}

function deriveOrigin(): { host: string; port: number; proto: 'http' | 'https'; base: string } {
  const custom = str('R2_CUSTOM_HOST');
  if (custom) {
    const u = new URL(custom.startsWith('http') ? custom : `https://${custom}`);
    const proto = u.protocol === 'http:' ? 'http' : 'https';
    return {
      host: str('CLUSTER_IP') ?? u.hostname,
      port: num('CLUSTER_PUBLIC_PORT', proto === 'https' ? 443 : Number(u.port) || 80),
      proto,
      base: `${proto}://${u.hostname}${u.port ? `:${u.port}` : ''}`,
    };
  }
  const host = required('CLUSTER_IP');
  const proto = bool('CLUSTER_BYOC', true) ? 'https' : 'http';
  const port = num('CLUSTER_PUBLIC_PORT', proto === 'https' ? 443 : 80);
  return { host, port, proto, base: `${proto}://${host}:${port}` };
}

function load(): Config {
  const origin = deriveOrigin();
  const clusters = parseClusters(process.env);
  const prefix = (str('R2_BASE_PATH', '/') ?? '/')
    .replace(/^\/+/, '')
    .replace(/\/+$/, '');
  const measureMax = num('MEASURE_MAX', MEASURE_PROTOCOL_MAX);
  if (measureMax > MEASURE_PROTOCOL_MAX) {
    throw new Error(`MEASURE_MAX 不能超过主控协议上限 ${MEASURE_PROTOCOL_MAX}`);
  }
  return {
    clusters,
    clusterId: clusters[0]!.id,
    clusterSecret: clusters[0]!.secret,
    control: str('CLUSTER_BMCLAPI', 'https://openbmclapi.bangbang93.com')!,
    publicHost: origin.host,
    publicPort: origin.port,
    publicProto: origin.proto,
    byoc: bool('CLUSTER_BYOC', true),
    noFastEnable: bool('NO_FAST_ENABLE', false),
    // 上报给主控的“节点风味”：runtime 是本进程，storage 是真正的数据面（R2 源站）
    flavor: {
      runtime: str('FLAVOR_RUNTIME', `Node.js/${process.version} openbmclapi-r2/${VERSION}`)!,
      storage: str('FLAVOR_STORAGE', 'r2')!,
    },

    r2Endpoint: normalizeEndpoint(required('R2_API')),
    r2AccessKey: required('R2_AK'),
    r2SecretKey: required('R2_SK'),
    r2Bucket: str('R2_BUCKET', 'oba')!,
    r2Prefix: prefix ? `${prefix}/` : '',
    originBase: origin.base,
    r2NoProxy: noProxyFromEnv(),

    measureMax,
    measureJobs: num('MEASURE_JOBS', 4),
    measurePartMiB: num('MEASURE_PART_MIB', 5),
    measureContentType: str('MEASURE_CONTENT_TYPE', 'application/octet-stream')!,
    measureMode: (str('MEASURE_MODE', 'copy') as 'copy' | 'upload') ?? 'copy',
    measureSourceKey: str('MEASURE_SOURCE_KEY', '.internal/measure-source')!,
    measureVerify: bool('MEASURE_VERIFY', true),
    measureCacheControl: str('MEASURE_CACHE_CONTROL', 'no-store')!,
    downloadCacheControl: str('DOWNLOAD_CACHE_CONTROL', 'public, max-age=31536000, immutable')!,

    syncConcurrency: str('SYNC_CONCURRENCY') ? num('SYNC_CONCURRENCY', 4) : undefined,
    syncBufferLimitMiB: num('SYNC_BUFFER_LIMIT_MIB', 32),
    uploadParallelParts: num('UPLOAD_PARALLEL_PARTS', 4),
    requestTimeoutMs: num('REQUEST_TIMEOUT_MS', 120_000),
    socketTimeoutMs: num('SOCKET_TIMEOUT_MS', 60_000),
    syncRetries: num('SYNC_RETRIES', 5),
    stateDir: resolve(str('STATE_DIR', './state')!),
    allowPartialEnable: bool('ALLOW_PARTIAL_ENABLE', false),

    keepaliveZeroCounters: true,

    opConcurrency: Math.max(1, num('CLUSTER_OP_CONCURRENCY', 5)),
    startStaggerMs: Math.max(0, num('CLUSTER_START_STAGGER_MS', 1000)),
    onlineCount: parseOnlineCount(),
    socketForceNew: bool('CLUSTER_SOCKET_FORCE_NEW', true),

    logLevel: str('LOG_LEVEL', 'info')!,
    dryRun: bool('DRY_RUN', false),
    keepaliveIntervalMs: num('KEEPALIVE_INTERVAL_MS', 60_000),
    checkFileIntervalMs: num('CHECK_FILE_INTERVAL_MS', 600_000),
  };
}

function readSecret(name: string): string | undefined {
  const file = str(`${name}_FILE`);
  if (!file) return undefined;
  try {
    return readFileSync(file, 'utf8').trim();
  } catch {
    return undefined;
  }
}

let cached: Config | undefined;

export function getConfig(): Config {
  if (!cached) cached = load();
  return cached;
}

/** 打印到日志用的安全摘要（不含任何密钥） */
export function describeConfig(c: Config): Record<string, unknown> {
  return {
    clusterId: `${c.clusterId.slice(0, 4)}…`,
    clusters: c.clusters.map((x) => `${x.id.slice(0, 4)}…`),
    clusterCount: c.clusters.length,
    onlineCount: c.onlineCount ?? '(全部)',
    control: c.control,
    origin: `${c.publicProto}://${c.publicHost}:${c.publicPort}`,
    originBase: c.originBase,
    byoc: c.byoc,
    r2: { endpoint: c.r2Endpoint, bucket: c.r2Bucket, prefix: c.r2Prefix || '(root)' },
    measure: {
      max: c.measureMax,
      jobs: c.measureJobs,
      partMiB: c.measurePartMiB,
      mode: c.measureMode,
      sourceKey: c.measureSourceKey,
    },
    sync: {
      concurrency: c.syncConcurrency ?? '(主控下发)',
      bufferLimitMiB: c.syncBufferLimitMiB,
      retries: c.syncRetries,
    },
    counters: 'keep-alive 恒回 hits=0 bytes=0（数据面不在本进程）',
    dryRun: c.dryRun,
    stateDir: c.stateDir,
  };
}
