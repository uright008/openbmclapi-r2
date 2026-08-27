# OpenBMCLAPI 协议还原

依据 `vendor/openbmclapi`（v1.14.0，commit `c0488cd`）源码逐行核对，并用主控线上端点实测补充。
引用格式 `文件:行` 均指 `vendor/openbmclapi/src/` 下路径。

## 0. 三个角色

| 角色 | 代码里的名字 | 实际承担 |
| --- | --- | --- |
| 主控 control | `prefixUrl` = `https://openbmclapi.bangbang93.com`（`cluster.ts:62`） | 闭源。发 token、发文件清单、发配置、给启动器做 302 路由、探测/巡检节点 |
| 分发端 node（本仓库语境下的"客户端"） | `Cluster` 类 + express + storage | 注册上线、同步文件、**对外服务文件**、带宽测量 |
| 启动器 launcher | 无（HMCL/PCL/…） | 请求 bmclapi2 的规范路径，被 302 到某个分发端的 `/download/<hash>` |

## 1. 身份：challenge → token → Bearer

```
GET  {主控}/openbmclapi-agent/challenge?clusterId=<mongoId>   -> { challenge }
POST {主控}/openbmclapi-agent/token
     { clusterId, challenge, signature: HMAC_SHA256(secret, challenge).hex }
                                                              -> { token, ttl }
POST {主控}/openbmclapi-agent/token { clusterId, token }        -> { token, ttl }   # 刷新
```

* `clusterId` 必须是 mongodb ObjectId（实测报错 `clusterId must be a mongodb id`）。
* 之后所有打主控的 HTTP 请求带 `Authorization: Bearer <token>`（`cluster.ts:102-124`，白名单域名判定见 `cluster.ts:49,85`）。
* socket.io 握手用 `auth: { token }`（`cluster.ts:422-435`）。
* 见 `token.ts:39-83`。

## 2. 数据面：分发端对公网暴露的路由**只有三条**

`cluster.setupExpress()`（`cluster.ts:286-348`）：

| 路由 | 签名对象 | 行为 |
| --- | --- | --- |
| `GET /download/:hash(\w+)` | `hash` 本身 | 校验 `s`/`e`；缓存未命中时 `GET {主控}/openbmclapi/download/{hash}?noopen=1` 回填；响应头 `x-bmclapi-hash: <hash>`；正文由 storage 决定（file: `sendFile`；minio/oss: **302 到预签名 URL**，`minio.storage.ts:112`） |
| `GET /measure/:size(\d+)` | `baseUrl + path`，即 `/measure/<size>` | `size > 200 -> 400`；`content-length = size*1MiB`，正文是 `Buffer.alloc(1MiB,'0066ccff','hex')` 重复 `size` 次（`measure.route.ts:10-21`） |
| `GET /auth` | 从 `x-original-uri` 取 `basename(path)` | 只给 nginx `auth_request` 用，204/403（`auth.route.ts`，`nginx/nginx.conf:78-88`） |

### 签名算法

```
s = base64url( sha1( secret + hash|"/measure/<size>" + e ) )
e = base36( 过期时间毫秒 )           校验 Date.now() < parseInt(e, 36)
```
见 `util.ts:10-20`。查询串只有 `s`、`e`，外加 nginx 用来拼 `Content-Disposition` 的 `name`
（`nginx.conf:20-24,55`；`file.storage.ts:76-79`；`minio.storage.ts:104-112`）。

### 线上实测（主控确实只发这种 URL）

```
GET https://bmclapi2.bangbang93.com/versions/1.20.1/version.json
  -> 302 /v1/packages/c0de5c449687b39537226061fe3f2600ae77bf87/1.20.1.json
  -> 302 https://19.749333.xyz:443/download/c0de5c449687b39537226061fe3f2600ae77bf87
           ?name=1.20.1.json&s=dUHc8xkHnTuiqRnSXH_vw_3eM-Q&e=mtbg31h9
           (响应头 x-bmclapi-hash: c0de...)
```
`9.749333.xyz:443` 说明 **BYOC + 自有域名 + 443** 是被接受的形态。

> 结论：分发端的 URL 空间只有 `/download/<hash>` 和 `/measure/<n>`，
> 二者都是"纯路径可寻址"的，**查询串（`name`/`s`/`e`）与内容无关**。

## 3. 控制面：socket.io v4

主控握手实测：`{"sid":...,"upgrades":["websocket"],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}`

| 事件 | 载荷 | 说明 |
| --- | --- | --- |
| `port-check` → ack | `{host, port, version, byoc, noFastEnable, flavor}` | 主控反向探测 `https?://host:port`（`cluster.ts:471-488`） |
| `enable` → ack | 同上，超时 5m | 注册上线（`cluster.ts:586-619`） |
| `keep-alive` → ack | `{time, hits, bytes}` | 每 60s；`bytes/hits` 增量会被扣回（`keepalive.ts:63-83`）；连续 3 次失败 → disable+reconnect+enable；ack 假值 → 视为被踢 |
| `disable` → ack | `null` | 下线 |
| `request-cert` → ack | → `{cert, key}` | 非 BYOC 时向主控领 `*.openbmclapi.933.moe` 证书 |
| ← `message` / `warden-error` / `disconnect` | | 巡检异常回报 |

`flavor = {runtime, storage}`（`config.ts:29-36`）—— 存储类型会上报给主控。

## 4. 文件清单与同步

```
GET {主控}/openbmclapi/files?lastModified=<ms>   -> zstd( avro [ {path,hash,size,mtime} ] )   # 204 = 无变更
GET {主控}/openbmclapi/configuration             -> { sync: { source, concurrency } }
GET {主控}{file.path}                             -> 302 -> 别的节点 -> 字节            # 跟随重定向
POST {主控}/openbmclapi/report                    { urls: [...重定向链], error }
```

* avro schema 见 `constants.ts:3-14`，解码见 `cluster.ts:151-168`。
* `file.path` 是**规范路径**（例如 `/versions/1.20.1/version.json`、`/maven/...`），
  节点直接从主控请求它，跟 302 拿到字节（`cluster.ts:206-210`）。
* 校验：`hash.length === 32 -> md5`，否则 `sha1`（`file.ts:3-12`）。
* 落盘 key：`hashToFilename(hash) = <hash 前 2 位>/<hash>`（`util.ts:5-8`）。
  —— 这是文件系统分片的产物，**不是**请求路径。
* `sync.source` 在上游只被打印、实际未用于下载（`cluster.ts:189`）。
* GC：列存储，删掉不在清单里的对象（`minio.storage.ts:118-138`）。
* 启动顺序（`bootstrap.ts:17-112`）：
  `token → storage.init → connect → request-cert → listen → portCheck → configuration → getFileList
   → syncFiles → gc → enable → 每 10m 增量 files/sync`

## 5. 由此得到的"R2 承担一切"设计

1. 数据面 = **对象存储自身**。R2 的 custom-domain public bucket 就是 HTTP 源站：
   `GET /download/<hash>?name=&s=&e=` → 对象 key `download/<hash>`；查询串被天然忽略。
   → 这就是"**以主控请求的路径存文件，不要管请求查询串**"，同时把原版 `ab/<hash>` 布局改成 `download/<hash>`。
2. `/measure/<n>`（n = 1..200，且上限是 200）在纯对象存储里没有计算能力，
   必须**穷举物化**成 200 个对象：`measure/1 … measure/200`，合计 `20100 MiB ≈ 19.63 GiB`。
   内容用同一 pattern 重复，长度必须精确等于 `n * 1048576`。
3. 分发端因此只剩**控制面**：token / socket.io(port-check,enable,keep-alive,disable,cert)
   / 拉清单 / 同步写 R2 / GC / 异常上报 —— 即"除服务文件以外的所有原版功能"。
   进程可以完全不 listen、不需要公网带宽、不需要证书。
4. 节点对主控的可见性是 `CLUSTER_IP:CLUSTER_PUBLIC_PORT`。把这对值指向 Cloudflare
   （自有域名 + `CLUSTER_BYOC=true` + 443）后，主控的探测与所有真实下载都落在 Cloudflare 边缘，
   **一个字节都不经过本地进程** —— 即"完全不经过当前客户端的客户端"。

### 需要额外补掉的三个副作用

| 副作用 | 原版怎么做 | 本方案 |
| --- | --- | --- |
| `keep-alive` 的 `hits/bytes` | nginx access log 或 `res.socket.bytesWritten`（`cluster.ts:394-404`、`file.storage.ts:80-101`） | 从 Cloudflare 侧统计回填（Worker 计数器 / R2 分析 API），否则恒为 0 |
| 未命中回填 `downloadFile()` | 请求路径上顺手从主控拉（`cluster.ts:515-527`） | 请求路径上没有进程 → 靠"先全量同步再 enable"，或加一个只做 miss-fill 的 Worker |
| `Content-Disposition: name` | nginx 用 `?name=`（`nginx.conf:55`） | 同步时把 `basename(file.path)` 写进对象的 `httpMetadata`，或干脆忽略 |

## 6. 已知风险

* 主控 README 明写"暂时不接受国外节点"，Cloudflare 是 anycast 海外出口，注册/巡检可能被拒。
* `r2.dev` 公共开发 URL 有限速且"不得用于生产"，必须用 custom domain（免费可绑，但 R2 需开通）。
* `port-check` 发生在 `syncFiles` **之前**：若主控探测某个具体文件，空桶会 404 → 需要 miss-fill 兜底
  或先物化探针对象（原版此时 storage 也为空，故大概率只探测易答路由，实测前保留两种兜底）。
