# openbmclapi-r2 —— BMCLAPI 节点的「R2 源站 + 主控 agent」

把 [bangbang93/openbmclapi](https://github.com/bangbang93/openbmclapi) 的**数据面**换成 Cloudflare R2
（custom domain 直连桶，不跑 Worker、不跑容器、不占公网端口），**控制面**用本仓库这个小 agent
去接主控（socket.io + HTTP API）。目标：零常驻服务器进程、文件不丢、跟着主控清单走。

```
启动器 ──HTTPS──> Cloudflare ──custom domain──> R2 桶 oba         （数据面：只有对象，没有代码）
                      ▲
本仓库 agent ──socket.io/HTTP──> openbmclapi.bangbang93.com       （控制面：注册/心跳/同步指令）
agent ──S3 API──> R2                                              （灌数据：清单 diff + multipart）
```

## 核心决定：对象 key 就是「请求路径」，查询串一概不看

主控发给启动器的 URL 只有两种形态（实测抓自 `https://openbmclapi.bangbang93.com/openbmclapi/binary`）：

```
https://<node>:<port>/download/<hash>?name=<basename>&s=<sign>&e=<expiry>
https://<node>:<port>/measure/<size>?s=<sign>&e=<expiry>
```

`?name=` 只影响下载时的 `Content-Disposition`；`?s=&e=` 只是节点自己算的 HMAC 式签名。
两者都与「要取哪个对象」无关。于是：

| 请求路径 | 桶内对象 key |
| --- | --- |
| `/download/c0de5c44…bf87?s=…&e=…` | `download/c0de5c44…bf87` |
| `/measure/120?s=…&e=…` | `measure/120` |

原版把 hash 分片成 `<hash前2>/<hash>`（`src/util.ts:5-8`）是为了本地文件系统目录不要太大，
对对象存储毫无意义，弃用。R2 custom domain 会直接用 URL path 查对象，所以这条规则一旦成立，
**整个数据面就不需要任何计算**。

签名逻辑核对（`src/r2/keys.ts` 的测试里逐条对齐）：

* `checkSign`（原版 `src/util.ts:10-20`）签的就是裸 hash，`GET /download/:hash`（`file.route.ts:47`）
  也是 `req.params.hash` 直接当文件名 → 路径与内容一一对应，成立。
* `measure` 签的是 `req.originalUrl`（`measure.route.ts:25`），而它本来只有 `/:size(\d+)` 一种形态。
* 结论：**没有任何一处需要解析查询串才能定位内容。**

## 为什么 measure 必须「穷举」成真实对象

`GET /measure/<size>` 的正文长度必须精确 = `size * 1MiB`，pattern 是
`Buffer.alloc(1MiB, '0066ccff', 'hex')`（`measure.route.ts:15`）。主控用它测节点带宽并参与排名。
纯 R2 源站没有计算能力，所以 0…200 这 201 个尺寸必须提前物化：

```bash
npx tsx src/cli.ts measure          # 0..MEASURE_MAX 全部物化
npx tsx src/cli.ts measure --sizes=100-110,200 --force
```

实测 200 是硬上限（`configuration.measureMaxSize` 与 `size<=200` 判断、以及
`/__openbmclapi-config/sizeDistribution` 都停在 200），所以穷举是有界的。

**上行只要 200 MiB，不是 19.6 GiB**：R2 的 S3 兼容层支持 `UploadPartCopy` 带
`x-amz-copy-source-range`（服务端按字节范围复制）。先真实上传一个
`.internal/measure-source`（200 MiB pattern），其余每个尺寸都用 5 MiB 分片复制拼装。
注意对照组：`CopyObject` 的 `CopySourceRange` 会被 R2 **静默忽略**（整对象复制），
所以只能走 multipart。若哪天这个能力没了，`MEASURE_MODE=upload` 退回逐个真实上传。

## 上线前必查：边缘缓存策略

`npx tsx src/cli.ts probe-cache` 是一道上线的硬门禁，它检查三件事：

1. **未命中不能被缓存**。默认配置下 Cloudflare 会把 404 也缓存一年
   （实测：`cf-cache-status: HIT`、`cache-control: max-age=31536000`）。后果是致命的：
   主控的 port-check / 巡检先于同步打到源站，任何一次未命中就把那个 PoP 的 404 钉死一年，
   之后必然判定节点异常。需要在 zone 上加规则让 404 `Bypass` + `no-store`。
2. **cache key 必须忽略查询串**。否则 `?s=<sign>&e=<expiry>` 会把同一对象的缓存打散成碎片。
   （现网 zone 规则已满足：`/measure/1` 与 `/measure/1?s=1&e=2` 命中同一条目。）
3. **Range 必须可用**（`206` + 正确的 `content-range`），主控与启动器都会分块取。

当前状态（zone `uright.icu`，Free 计划）：三项全绿；200 响应被边缘缓存一年，404 一律 BYPASS。

## 命令

```bash
npx tsx src/cli.ts doctor            # 配置 / 与 R2 与主控的连通性
npx tsx src/cli.ts token             # 取一次主控 token，确认握手通
npx tsx src/cli.ts manifest          # 拉文件清单，输出统计 + 前缀分布
npx tsx src/cli.ts measure           # 穷举 measure/0..200（服务端复制）
npx tsx src/cli.ts sync              # 按清单 diff 灌缺失文件（可反复中断，幂等）
npx tsx src/cli.ts sync --limit=20 --no-gc
npx tsx src/cli.ts probe-cache       # 边缘缓存体检（上线门禁）
npx tsx src/cli.ts verify --sample=20 # 源站 HTTP 取回的字节 == 清单 hash
npx tsx src/cli.ts gc                # 删掉清单里已经没有的 download/*
npx tsx src/cli.ts run               # 常驻：measure + sync + 心跳 + 端口自检 + 周期同步
```

`run` 里控制面只做四件事：`get-configuration` / `request-file-list` / `get-shutdown-signal`
三个事件的 ack，HTTP 侧的 `/openbmclapi/proxy` 转发，以及 `keep-alive` 里带上真实磁盘占用与
port-check 结果。同步策略完全按主控 `configuration` 里的 `source/concurrency/timeout/retryCount`
来（`src/run.ts`）。

## 多 cluster 共用一个上线

一份 R2 数据 + 同一个源站 origin，可以同时挂 N 个 cluster 身份（比如 10 个）：

```bash
# .env（二选一）
CLUSTERS='[{"id":"<cluster1>","secret":"<s1>"},{"id":"<cluster2>","secret":"<s2>"}]'
# 或传统单组 + 编号扩展：CLUSTER_ID/CLUSTER_SECRET，外加 CLUSTER_ID_2/CLUSTER_SECRET_2 …
```

原理：文件清单是主控全局的、与 cluster 无关，所以 `measure` 穷举和 `sync` 灌桶**只跑一次**；
`run` 为每个身份各起一条 socket.io 通道，各自做 token → port-check → enable → keep-alive。
日志里每个通道带 `[<id前6位>]` 前缀，哪个被主控拒绝一眼能分清；一个被踢只重注册它自己，
不影响其它。`inspect` 会逐个验 token。

注意：这是“一个 origin 报 N 次名”。如果主控按 host 去重节点，只有第一个能 enable——
看 `run` 日志里第 2 个起的 port-check/enable 回什么就知道了。

## 配置

`.env`（见 `.env.example`）。关键项：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CLUSTER_ID` / `CLUSTER_SECRET` | — | 单 cluster 身份；secret **绝不进 git** |
| `CLUSTERS` | — | 多 cluster 共用一个上线：`[{"id":"…","secret":"…"}]` JSON 数组 |
| `CLUSTER_ID_2` / `CLUSTER_SECRET_2` … | — | 多 cluster 的编号写法（`CLUSTERS` 优先） |
| `R2_ACCOUNT_ID` / `R2_BUCKET` / `R2_AK` / `R2_SK` | — | S3 API 凭据 |
| `R2_CUSTOM_HOST` | — | 桶的 custom domain，即注册给主控的 origin |
| `R2_PREFIX` | 空 | 一个桶服务多节点时用；GC 只在该前缀内生效 |
| `MEASURE_MAX` | 200 | 穷举上界 |
| `MEASURE_MODE` | `copy` | `copy` 服务端复制 / `upload` 逐个真实上传 |
| `MEASURE_SOURCE_KEY` | `.internal/measure-source` | 复制原料 |
| `SYNC_CONCURRENCY` | 0（用主控下发值） | 实测直连 4 流是上行甜点（15.85 MiB/s），16 流崩塌到 2.58 MiB/s |
| `SKIP_PORT_CHECK` | `false` | 设 `true` 才跳过主控端口自检 |

## 与原版的行为差异（诚实清单）

* **`hits`/`bytes` 恒为 0**。数据面不在本进程里（启动器直接打 Cloudflare），
  `keep-alive` 的统计字段只能报 0，主控算不出真实带宽贡献 → 排名权重吃亏。
  缓解：边缘缓存命中率高，实测单 PoP 吞吐比家宽节点好；带宽统计其实由
  `measure` 探测体现。
* **`GET /` 返回 R2 的 404 而不是 `OpenBMCLAPI master branch by bangbang93`**。
  主控端口自检取的是 `/download/<hash>`（`utils.ts:150`）不是 `/`，所以无影响。
* **`/.internal/*` 由 zone/防火墙挡在边缘**（实测 403→200 视规则而定）。它只是个填充物对象，
  不含敏感信息；`gc` 不碰它（GC 只列举 `download/` 前缀）。
* **没有 `Cache-Control` 的精细分层**：所有对象 1 年。对象 key 由内容 hash 决定，
  同 key 换字节在语义上不可能发生；若确实需要替换， purge 对应 URL。
* **`Content-Disposition`** 靠原版 nginx 的 `?name=` 参数，我们不看查询串，
  退化成「启动器自己取 basename」——原版 `?name=` 缺失时也是这个行为（`file.route.ts:93-100`）。

## 实测数字（2026-08-27，家用宽带 + TUN 直连）

| 项 | 值 |
| --- | --- |
| 清单 | 224 542 条 / 214 834 个唯一 hash / 190.44 GiB |
| 桶内上行 1 流 | 4.36 MiB/s |
| 桶内上行 4 流 | **15.85 MiB/s**（甜点） |
| 桶内上行 16 流 | 2.58 MiB/s（拥塞崩塌，别这么配） |
| 对等节点单流下载 | 8–16 MiB/s |
| measure 物化 | 201 个对象，真实上行 200 MiB，服务端复制 5.92 GiB |

## 代码结构

```
src/
  cli.ts              子命令入口
  config.ts           env 解析（含 measure/sync 全部旋钮）
  control/
    token.ts          主控 token：sha256(clusterId) 作 key+iv 的 AES-256-CBC/PKCS7，base64
    http.ts           files / configuration / proxy 转发（zstd 魔数嗅探 + avro 解码）
    download.ts       302 链跟取、token 注入、失败上报 report-error
    socket.ts         socket.io：get-configuration / request-file-list / get-shutdown-signal
  r2/
    keys.ts           ★ 唯一的路由规则：key = 请求路径
    s3.ts             S3Client（keep-alive、socket 硬超时、maxAttempts=3）
    store.ts          head/list/put/multipart（分片并发、流式、hash 边传边算）
    measure.ts        pattern 生成 + 服务端 UploadPartCopy(range) 穷举
    mime.ts           对齐上游 nginx mime.types 子集
  sync/
    sync.ts           清单 diff → 拉取 → 校验 → 落桶；GC
    verify.ts         抽样回读比对 hash
    probe.ts          边缘缓存门禁
  run.ts              常驻编排
tools/
  bench.mjs           吞吐 / R2 能力探针（UploadPartCopy、CopyObject range）
  bench-parallel.mjs  并发扫描，找上行甜点
  cache-audit.mjs     zone 规则读取 + 行为探针（wrangler 的 OAuth token 只有 zone:read）
  probe-peer.ts       对等节点单流下载测速
test/
  keys.test.ts        路径↔key 等价性、穿越防护、与原版签名语义一致
  measure.test.ts     pattern 逐字节、分片边界连续、穷举有界
```

## 待办

* [ ] 数据面监控：R2 没有读请求日志（需要 Cloudflare Logpush/S3 logs）→ 至少接上
      Security Center 的 bucket 统计，或把 zone 的 Cache Reserve / 边缘日志开一下。
* [ ] `hits/bytes` 若真影响排名，可考虑用 Worker 只读埋点（会与「不跑 Worker」的取舍冲突）。
* [ ] 上游 `openbmclapi` 若改了 measure 上限或 URL 形态，`measureMax` 与 `keys.ts` 要跟。
