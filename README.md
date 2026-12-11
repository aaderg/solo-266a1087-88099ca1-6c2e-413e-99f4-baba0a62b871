# 流式归档与热修控制台

采集端把二进制块流式 `PUT` 到归档服务；服务端在单进程内合批写入持久卷，并为每个
被确认的块分配递增序号。任一块都可按序号原样读回。长度或 SHA-256 不符的块被拒收，
不占用任何序号。

服务内置两种写入模式：

* **批提交（默认）**：连接先占一个写槽，再并入当前批。整批所有块都完成后才一起
  落盘。慢流停发时，同批已传完的快请求会一直挂起、没有回执；写槽占满后新上传排队。
* **热修**：运行中开启，不重启、不换 PID、不断开任何在途慢流。受阻的快请求立即单独
  落盘拿号；已收齐的慢流验过后追加到后续序号；断连或坏块被清退且不占号。开启后可
  设置未收齐流的内存暂存上限：超限的流溢出到卷内 `tmp/`，因此多路慢流与快写并发时
  快写不被阻塞，合法请求零失败，内存暂存不会超过上限。

诊断是只读的：查询状态不会改变任何在途流。页面展示 PID、占槽数、卡批慢流（实收 /
总字节、停顿时长）、陪等快请求与排队请求号及等待时长，以及三项字节数（净载荷、内存
暂存、卷总占用）。

## 启动

1. 构建镜像并启动：

```bash
docker compose up --build
# 打开 http://localhost:8080
```

离线或不允许构建时，可先 `docker build -t streaming-archive:local .` 再
`docker compose up -d`；Compose 文件已固定使用该镜像名。

默认卷 `streaming-archive-data` 挂载到容器的 `/data/archive`。`docker compose down`
保留卷；删除卷才会清空归档。

调整参数：

```bash
ARCHIVE_SLOTS=8 ARCHIVE_STAGING_LIMIT=33554432 docker compose up --build
ARCHIVE_PORT=9000 docker compose up --build
```

不用 Docker 也可以直接运行（仅需 Python 3.11，无第三方依赖）：

```bash
python3 -m app.main --port 8080 --volume ./data/archive --slots 4 --staging-limit 8388608
```

## 上传协议

```http
PUT /api/chunks
X-Chunk-Length: <块总字节数>
X-Chunk-SHA256: <整块的小写十六进制摘要>
X-Request-Label: <可选展示标签>
Content-Length: <与 X-Chunk-Length 相同>

<原始字节流>
```

`Content-Length` 或 `Transfer-Encoding: chunked` 二选一。浏览器对流式 `fetch` 请求体
无法设置 `Content-Length`，会自动使用 chunked；服务端按 HTTP/1.1 分块解码，多余字节
被读完丢弃并按声明长度判为不符，不会污染摘要。内置网页负载正是走 chunked 路径。

成功返回 `201`，响应体 `{"seq": N, "length": ..., "sha256": ..., "pid": ...}`，并带
`Location: /api/chunks/N`。拒收：

| 状态 | 含义 | 占号 |
|------|------|------|
| 400  | 头部非法、长度声明互相矛盾 | 否 |
| 422  | 实收长度或 SHA-256 不符 | 否 |
| 499  | 客户端中途断开 | 否 |

`GET /api/chunks/<seq>` 按序号流式返回原始字节。

## 接口

| 方法 | 路径 | 作用 |
|------|------|------|
| PUT  | `/api/chunks` | 流式上传一个块 |
| GET  | `/api/chunks/<seq>` | 按序号读回原字节 |
| GET  | `/api/chunks` | 分页列出已存块 |
| GET  | `/api/status` | 只读诊断快照 |
| POST | `/api/hotfix` | `{"enabled": true/false}` 开关热修 |
| POST | `/api/staging` | `{"limit": bytes}` 设置内存暂存上限 |
| POST | `/api/diagnose/selfcheck` | 用坏摘要走一次校验，证明不占号 |

关闭热修前必须排空在途流，否则返回 `409`。关闭后再跑慢流即可复现阻塞。

## 持久化与恢复

卷目录：

```
state.json          原子替换的清单：next_seq + 每个已回执块的元数据
blocks/<seq>.blk     每个已回执块的不可变原字节
tmp/                 提交暂存与超限溢出的临时文件
write.lock           进程间建议锁
```

提交是「先落盘、后发布」：块先 fsync 到 `tmp/`，改名进 `blocks/`，最后原子替换
`state.json`——清单替换才是提交点。重启时删除所有未出现在清单里的块（从未回执、序号
可复用），清理 `tmp/`，只保留已回执块，序号从 `next_seq` 继续递增。

无在途流时临时字节归零；卷总占用不超过净载荷的 1.1 倍加 1 MiB（清单与每块少量元数据
开销）。

## 测试

```bash
python3 -m unittest tests.test_archive -v
```

测试覆盖：按号读回、长度/摘要拒收不占号、慢流卡批与陪等快请求、槽位排队、热修即时
释放且 PID 不变、未排空拒关、坏块清退、内存上限与溢出、断连、崩溃恢复与序号续增。
