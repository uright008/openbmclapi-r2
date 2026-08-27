#!/usr/bin/env node
/**
 * 探针：主控按 User-Agent 中的版本号做 agent 版本门槛（BMCLAPI_AGENT_TOO_OLD）。
 * 目的：确定可被接受的 UA / 最小版本，并观察 files 端点的真实编码。
 * 用法: node tools/ua-probe.mjs
 */
import { createHmac } from 'node:crypto';
import { config as loadDotenv } from 'dotenv';

loadDotenv();

const base = process.env.CLUSTER_BMCLAPI ?? 'https://openbmclapi.bangbang93.com';
const clusterId = process.env.CLUSTER_ID;
const secret = process.env.CLUSTER_SECRET;
if (!clusterId || !secret) throw new Error('CLUSTER_ID / CLUSTER_SECRET 未设置');

const ch = await (await fetch(`${base}/openbmclapi-agent/challenge?clusterId=${clusterId}`)).json();
const signature = createHmac('sha256', secret).update(ch.challenge).digest('hex');
const { token } = await (
  await fetch(`${base}/openbmclapi-agent/token`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ clusterId, challenge: ch.challenge, signature }),
  })
).json();

const candidates = [
  'openbmclapi-cluster/1.12.0',
  'openbmclapi-cluster/1.13.0',
  'openbmclapi-cluster/1.14.0',
  'openbmclapi-cluster/1.15.0',
  'openbmclapi-cluster/2.0.0',
  'openbmclapi-r2/1.14.0',
  'openbmclapi-cluster/1.14.0-r2',
  'openbmclapi-cluster/latest',
  'Mozilla/5.0',
];

for (const ua of candidates) {
  const r = await fetch(`${base}/openbmclapi/configuration`, {
    headers: { authorization: `Bearer ${token}`, 'user-agent': ua },
  });
  const text = (await r.text()).replace(/\s+/g, ' ').slice(0, 160);
  console.log(String(r.status).padEnd(4), ua.padEnd(36), text);
}

const filesRes = await fetch(`${base}/openbmclapi/files`, {
  headers: { authorization: `Bearer ${token}`, 'user-agent': 'openbmclapi-cluster/1.14.0' },
});
const buf = Buffer.from(await filesRes.arrayBuffer());
console.log(
  `\nfiles -> HTTP ${filesRes.status} content-type=${filesRes.headers.get('content-type')} ` +
    `content-length=${filesRes.headers.get('content-length')} 实际 ${buf.length}B`,
);
console.log('前 8 字节:', buf.subarray(0, 8).toString('hex'), '(28b5fffd = zstd frame)');
