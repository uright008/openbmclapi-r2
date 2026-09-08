#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { ControlClient } from './control/http.js';
import { MIB, VERSION, describeConfig, getConfig, type Config } from './config.js';
import { logger, setLogLevel, humanBytes } from './log.js';
import { materializeMeasure, measureTotalBytes } from './r2/measure.js';
import { R2Store } from './r2/store.js';
import { downloadKey, measureKey } from './r2/keys.js';
import { parseRanges } from './util.js';

const log = logger('cli');

const HELP = `openbmclapi-r2 ${VERSION}

BMCLAPI 分发节点：数据面完全交给 Cloudflare R2，本进程只做控制面。

用法: pnpm|npm <cmd> [--flags]

  inspect              主控 + 桶 现状体检（清单规模、桶内对象、源站自检）
  measure              穷举物化 measure/0..MEASURE_MAX 到 R2
                         --sizes=0,1,10-20   只处理部分尺寸
                         --force             已存在也重写
                         --jobs=N
  sync                 按主控清单把缺失文件灌进 R2（单次）
                         --limit=N --no-gc
  run                  常驻：注册上线 + keep-alive + 周期增量同步
                         每个 cluster 独立 supervision，一个炸不连累其它
                         --clusters=N 只用前 N 个（确定性，调试用）
                         不传则按 CLUSTER_ONLINE_COUNT 随机抽（不填=全上）
                         --no-sync 跳过启动时的全量同步（周期同步照常）
  preflight            上线前探路：token→connect→port-check，不 enable 不写数据
                         --clusters=N 同上（不传同样走随机抽）
  status               只读：桶内外对比 / 计数来源
  verify               抽样：源站 HTTP 取回的字节与清单 hash 是否一致
                         --sample=N [--seed=K] [--all]
  probe-cache          边缘缓存体检：源站是否把 404 也缓存了（上线前必查）

多 cluster 共用一个上线：CLUSTERS='[{"id":"...","secret":"..."},...]'
  同一份 R2 数据 + 同一个源站，控制面按每个身份各连各的 socket。
  run 会逐个 port-check/enable/keep-alive；sync 只跑一次。

公共 flag: --dry-run  --verbose  --help
`;

async function main(): Promise<void> {
  const { values: flags, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      'dry-run': { type: 'boolean', default: false },
      verbose: { type: 'boolean', default: false },
      help: { type: 'boolean', default: false },
      force: { type: 'boolean', default: false },
      sizes: { type: 'string', default: undefined },
      jobs: { type: 'string', default: undefined },
      sample: { type: 'string', default: '10' },
      seed: { type: 'string', default: '1' },
      all: { type: 'boolean', default: false },
      limit: { type: 'string', default: undefined },
      'no-gc': { type: 'boolean', default: false },
      'no-measure': { type: 'boolean', default: false },
      'no-sync': { type: 'boolean', default: false },
      'skip-port-check': { type: 'boolean', default: false },
      clusters: { type: 'string', default: undefined },
    },
  });

  if (flags.help || positionals.length === 0) {
    process.stdout.write(HELP);
    return;
  }
  if (flags['dry-run']) process.env.DRY_RUN = 'true';
  setLogLevel(flags.verbose ? 'debug' : (process.env.LOG_LEVEL ?? 'info'));

  const cfg = getConfig();
  const cmd = positionals[0]!;
  log.debug('配置', describeConfig(cfg));

  switch (cmd) {
    case 'inspect':
      await cmdInspect(cfg);
      break;
    case 'measure':
      await cmdMeasure(cfg, flags);
      break;
    case 'sync': {
      const { runSync } = await import('./sync/sync.js');
      const stats = await runSync(cfg, { gc: !flags['no-gc'], limit: flags.limit ? Number(flags.limit) : undefined });
      if (stats.failed.length) process.exitCode = 1;
      break;
    }
    case 'run': {
      const { runForever } = await import('./run.js');
      await runForever(cfg, {
        measure: !flags['no-measure'],
        sync: !flags['no-sync'],
        skipPortCheck: flags['skip-port-check'],
        clusters: pickClusters(cfg, flags.clusters),
      });
      break;
    }
    case 'preflight': {
      const { preflightOrigin } = await import('./run.js');
      const rs = await preflightOrigin(cfg, {
        clusters: pickClusters(cfg, flags.clusters),
        skipPortCheck: flags['skip-port-check'],
      });
      for (const r of rs) {
        process.stdout.write(`${r.ok ? '  OK  ' : ' FAIL '} [${r.tag}] ${r.detail}\n`);
      }
      if (rs.some((r) => !r.ok)) process.exitCode = 1;
      break;
    }
    case 'status': {
      const { printStatus } = await import('./sync/sync.js');
      await printStatus(cfg);
      break;
    }
    case 'probe-cache': {
      const { probeEdgeCaching } = await import('./sync/probe.js');
      const rs = await probeEdgeCaching(cfg);
      if (rs.some((r) => !r.ok)) process.exitCode = 1;
      break;
    }
    case 'verify': {
      const { verifyOrigin } = await import('./sync/verify.js');
      await verifyOrigin(cfg, Number(flags.sample));
      break;
    }
    default:
      process.stderr.write(`未知命令 ${cmd}\n\n${HELP}`);
      process.exitCode = 2;
  }
}

async function cmdInspect(cfg: Config): Promise<void> {
  const control = new ControlClient(cfg);
  const store = new R2Store();

  process.stdout.write(`\n=== 配置 ===\n${JSON.stringify(describeConfig(cfg), null, 2)}\n`);

  process.stdout.write('\n=== 主控 ===\n');
  for (const c of cfg.clusters) {
    const cc = new ControlClient(cfg, c);
    await cc.token;
    process.stdout.write(`  token  ${c.id.slice(0, 6)}…  OK\n`);
  }
  const conf = await control.configuration();
  process.stdout.write(`  configuration   sync.source=${conf.sync.source} concurrency=${conf.sync.concurrency}\n`);
  const t0 = Date.now();
  const files = await control.files();
  const total = files.reduce((a, f) => a + f.size, 0);
  process.stdout.write(
    `  files           ${files.length} 条, 合计 ${humanBytes(total)}, 解码耗时 ${((Date.now() - t0) / 1000).toFixed(1)}s\n`,
  );

  const byPrefix = new Map<string, { n: number; bytes: number }>();
  for (const f of files) {
    const seg = '/' + f.path.split('/').filter(Boolean).slice(0, 2).join('/');
    const e = byPrefix.get(seg) ?? { n: 0, bytes: 0 };
    e.n++;
    e.bytes += f.size;
    byPrefix.set(seg, e);
  }
  process.stdout.write('\n=== 清单分布（按前 2 段，Top 20）===\n');
  for (const [seg, e] of [...byPrefix.entries()].sort((a, b) => b[1].bytes - a[1].bytes).slice(0, 20)) {
    process.stdout.write(`  ${seg.padEnd(38)} ${String(e.n).padStart(8)}  ${humanBytes(e.bytes).padStart(12)}\n`);
  }
  const histSpec: [string, (n: number) => boolean][] = [
    ['<64KiB', (n) => n < 64 * 1024],
    ['64KiB-1MiB', (n) => n >= 64 * 1024 && n < 1 * MIB],
    ['1-16MiB', (n) => n >= 1 * MIB && n < 16 * MIB],
    ['16-128MiB', (n) => n >= 16 * MIB && n < 128 * MIB],
    ['>=128MiB', (n) => n >= 128 * MIB],
  ];
  process.stdout.write('\n=== 尺寸分布 ===\n');
  for (const [label, pred] of histSpec) {
    let n = 0;
    let bytes = 0;
    for (const f of files) {
      if (pred(f.size)) {
        n++;
        bytes += f.size;
      }
    }
    process.stdout.write(`  ${label.padEnd(12)} ${String(n).padStart(8)}  ${humanBytes(bytes).padStart(12)}\n`);
  }
  const biggestFile = files.reduce((a, f) => (f.size > a.size ? f : a), files[0]!);
  process.stdout.write(
    `  最大单文件   ${biggestFile.path} ${humanBytes(biggestFile.size)}（分片阈值 5MiB，>4.995GiB 需特殊处理）\n`,
  );

  const mtotal = measureTotalBytes(Array.from({ length: cfg.measureMax + 1 }, (_, i) => i));
  process.stdout.write(
    `\n=== measure 物化计划 ===\n  ${cfg.measureMax + 1} 个对象, 合计 ${humanBytes(mtotal)}, ` +
      `key 例: ${store.rel(measureKey(store.layout, 1))} / ${store.rel(measureKey(store.layout, 200))}\n`,
  );

  process.stdout.write('\n=== 桶现状 ===\n');
  let n = 0;
  let bytes = 0;
  const sample: string[] = [];
  for await (const o of store.list()) {
    n++;
    bytes += o.Size ?? 0;
    if (sample.length < 5 && o.Key) sample.push(`${store.rel(o.Key)} (${o.Size}B)`);
  }
  process.stdout.write(`  对象 ${n} 个, ${humanBytes(bytes)}\n`);
  for (const s of sample) process.stdout.write(`    ${s}\n`);
  if (files[0]) {
    const rel = store.rel(downloadKey(store.layout, files[0].hash));
    process.stdout.write(`  清单首条是否已在桶内: ${rel} -> ${Boolean(await store.head(rel))}\n`);
  }

  process.stdout.write('\n=== 源站自检（不经过本进程）===\n');
  for (const probe of ['/measure/1', `/${store.rel(downloadKey(store.layout, files[0]?.hash ?? '0'.repeat(40)))}`]) {
    const url = cfg.originBase + probe;
    try {
      const res = await fetch(url, { method: 'GET', signal: AbortSignal.timeout(20_000), redirect: 'manual' });
      const len = Number(res.headers.get('content-length') ?? '-1');
      await res.body?.cancel();
      process.stdout.write(`  ${res.status} ${probe} content-length=${len}\n`);
    } catch (e) {
      process.stdout.write(`  ERR ${probe} ${(e as Error).message}\n`);
    }
  }
  process.stdout.write('\n');
}

/** --clusters=N：只用前 N 个身份（逐步加量验证时用）。不传则用全部。 */
function pickClusters(cfg: Config, raw: string | boolean | undefined): Config['clusters'] | undefined {
  if (raw === undefined) return undefined;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) throw new Error('--clusters 必须是正整数');
  if (n >= cfg.clusters.length) return undefined;
  log.warn(`只用前 ${n}/${cfg.clusters.length} 个身份`);
  return cfg.clusters.slice(0, n);
}

async function cmdMeasure(cfg: Config, flags: { force?: boolean; sizes?: string; jobs?: string }): Promise<void> {
  const sizes = flags.sizes ? parseRanges(flags.sizes, cfg.measureMax) : undefined;
  const res = await materializeMeasure({
    sizes,
    force: Boolean(flags.force),
    jobs: flags.jobs ? Number(flags.jobs) : undefined,
  });
  if (res.failed.length) process.exitCode = 1;
}

main().catch((e: unknown) => {
  log.error('致命错误:', e instanceof Error ? (e.stack ?? e.message) : String(e));
  process.exit(1);
});
