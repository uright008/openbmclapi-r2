/**
 * 一次性诊断：主控路由到的对等池到底能给我们多少吞吐。
 *   npx tsx tools/probe-peer.ts                 # 3 个大文件单流
 *   npx tsx tools/probe-peer.ts --parallel=20   # 20 路并发按真实尺寸分层，看聚合
 */
import { readFileSync } from 'node:fs';
import { ControlClient } from '../src/control/http.js';
import { ControlDownloader } from '../src/control/download.js';
import { MIB, getConfig } from '../src/config.js';
import { mapWithConcurrency } from '../src/util.js';

const argv = process.argv.slice(2);
const flag = (k: string, d?: string) => argv.find((a) => a.startsWith(`--${k}=`))?.split('=')[1] ?? d;
const parallel = Number(flag('parallel') ?? 0);

const cfg = getConfig();
const raw = JSON.parse(readFileSync('state/manifest.json', 'utf8')) as {
  files: { path: string; hash: string; size: number }[];
};
const client = new ControlClient(cfg);
const dl = new ControlDownloader(cfg, () => client.token);

async function grab(f: { path: string; size: number }): Promise<{ bytes: number; seconds: number; err?: string }> {
  const t0 = Date.now();
  try {
    const r = await dl.open(f.path);
    let n = 0;
    for await (const ch of r.body) n += (ch as Buffer).length;
    return { bytes: n, seconds: (Date.now() - t0) / 1000 };
  } catch (e) {
    return { bytes: 0, seconds: (Date.now() - t0) / 1000, err: (e as Error).message.slice(0, 70) };
  }
}

if (!parallel) {
  const big = raw.files.filter((f) => f.size > 8 * MIB && f.size < 40 * MIB).slice(0, 3);
  for (const f of big) {
    const r = await grab(f);
    console.log(
      `${(f.size / MIB).toFixed(1).padStart(7)} MiB  ${(r.bytes / r.seconds / MIB).toFixed(2).padStart(6)} MiB/s  ${r.seconds.toFixed(1).padStart(6)}s  ${f.path.slice(0, 52)}`,
    );
  }
  process.exit(0);
}

const bands = [
  raw.files.filter((f) => f.size < 64 * 1024),
  raw.files.filter((f) => f.size >= 64 * 1024 && f.size < MIB),
  raw.files.filter((f) => f.size >= MIB && f.size < 16 * MIB),
  raw.files.filter((f) => f.size >= 16 * MIB),
];
const per = Math.ceil(parallel / bands.length);
const picks = bands.flatMap((b) => b.slice(0, per));
const t0 = Date.now();
let done = 0;
let ok = 0;
const errs: string[] = [];
const sizes = await mapWithConcurrency(picks, parallel, async (f) => {
  const r = await grab(f);
  done++;
  if (r.err) errs.push(r.err);
  else ok++;
  process.stdout.write(`\r  完成 ${done}/${picks.length} 成功 ${ok} 失败 ${errs.length}   `);
  return { bytes: r.bytes, size: f.size };
});
const total = sizes.reduce((a, b) => a + b.bytes, 0);
const want = sizes.reduce((a, b) => a + b.size, 0);
const s = (Date.now() - t0) / 1000;
console.log('');
console.log(
  `并发 ${parallel}：${picks.length} 个文件（应取 ${(want / MIB).toFixed(1)} MiB，实取 ${(total / MIB).toFixed(1)} MiB）/ ${s.toFixed(1)}s -> ${(total / s / MIB).toFixed(2)} MiB/s 聚合（成功 ${ok}，失败 ${errs.length}）`,
);
if (errs.length) console.log('失败样本:', [...new Set(errs)].slice(0, 3).join(' | '));
