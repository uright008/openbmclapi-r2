import { createServer, type Server } from 'node:http';
import { Readable } from 'node:stream';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ControlDownloader } from '../src/control/download.js';

/**
 * 守护「防崩溃 / 防 locked」修复：
 *  - open() 返回的 body 必须带兜底 error 监听（网络断时 Unhandled 'error' event 会炸掉进程）；
 *  - 重定向链只消费最终响应，3xx 的 body 被正确丢弃。
 */

let server: Server;
let base = '';

beforeAll(async () => {
  server = createServer((req, res) => {
    if (req.url === '/redirect') {
      res.writeHead(302, { location: '/final' });
      res.end();
      return;
    }
    if (req.url === '/missing') {
      res.writeHead(404, { 'content-type': 'text/plain' });
      res.end('not found');
      return;
    }
    res.writeHead(200, { 'content-length': '2048', 'content-type': 'application/octet-stream' });
    res.end(Buffer.alloc(2048, 0x42));
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const { port } = server.address() as { port: number };
  base = `http://127.0.0.1:${port}`;
});

afterAll(() => server.close());

function dl(): ControlDownloader {
  return new ControlDownloader({ control: base } as never, async () => 'tok');
}

describe('ControlDownloader.open', () => {
  it('返回的 body 带兜底 error 监听器，且能正常读完', async () => {
    const res = await dl().open('/ok.bin');
    expect(res.status).toBe(200);
    expect(res.body).toBeInstanceOf(Readable);
    // 防崩溃修复：没有人在读时（分片并发等待 / destroy 后）底层错误必须不会 unhandled
    expect(res.body.listenerCount('error')).toBeGreaterThanOrEqual(1);
    let total = 0;
    for await (const c of res.body) total += (c as Buffer).length;
    expect(total).toBe(2048);
  });

  it('跟随 302 重定向，只返回最终响应', async () => {
    const res = await dl().open('/redirect');
    expect(res.status).toBe(200);
    expect(res.redirectUrls).toEqual([`${base}/redirect`, `${base}/final`]);
    let total = 0;
    for await (const c of res.body) total += (c as Buffer).length;
    expect(total).toBe(2048);
  });

  it('非 2xx 抛错并携带 status，便于重试判定', async () => {
    await expect(dl().open('/missing')).rejects.toMatchObject({ status: 404 });
  });
});
