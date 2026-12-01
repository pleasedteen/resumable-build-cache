# artifact-cache

本地持久化产物缓存，供**同一台机器上的多个独立构建进程**共用。支持乱序分段写入、
进程被强制结束后的字节级接手、写入轮次隔离、容量硬上限与分级回收，每次读取都做
完整摘要校验。纯 Node.js / TypeScript 实现，无原生编译依赖。

## 安装与测试

```bash
npm install
npm test          # 一条命令：编译并运行全部 23 个测试（实测约 2 秒，远低于 80 秒）
```

测试覆盖真实多进程场景（`tests/worker.ts` 是独立进程夹具，由父进程 SIGKILL）：

| 场景 | 测试文件 |
| --- | --- |
| 乱序写入、缺口查询、幂等去重、不可改写、摘要校验 | `tests/basic.test.ts` |
| 真实多进程接手、强杀、陈旧锁、并行读、轮次隔离、硬上限 | `tests/multiprocess.test.ts` |
| TTL 暂存回收、完成产物 LRU、读保护与租约释放、刚好占满额度、自动回收 | `tests/reclamation.test.ts` |
| 崩溃在各写入窗口、孤儿临时副本、跨进程正文损坏、逐份计费 | `tests/crash.test.ts` |

仅在测试期使用临时目录（`os.tmpdir()` 下），结束自动清理。

## 快速上手（Node.js 调用入口）

```ts
import { ArtifactCache, sha256 } from 'artifact-cache';
import { readFileSync } from 'node:fs';

const cache = await ArtifactCache.open({
  root: '/var/lib/my-build-cache',
  capacityBytes: 512 * 1024 * 1024, // 容量硬上限
  stagingTtlMs: 30 * 60 * 1000,     // 暂存 30 分钟没收到新字节即可回收
});

const body = readFileSync('artifact.tar');
const digest = sha256(body);

// 1. 开启一轮写入，提交产物标识、预期长度、整体摘要
const { round } = await cache.beginWrite('my-artifact', body.length, digest);

// 2. 乱序补交字节段（offset + Buffer，段摘要可省略由库计算）
await cache.writeSegment('my-artifact', round, 100, body.subarray(100, 200));
await cache.writeSegment('my-artifact', round, 0, body.subarray(0, 100));

// 3. 查询缺口（只读该轮次的 meta.json，不扫库、不重读正文）
const { gaps, complete } = await cache.queryGaps('my-artifact');

// 4. 收齐且整体摘要校验通过后才可命中；每次读取都重新完整校验
const data = await cache.read('my-artifact');
```

### API

| 方法 | 说明 |
| --- | --- |
| `ArtifactCache.open(options)` | 打开/初始化缓存，自动清理上次异常退出的孤儿文件与陈旧读租约 |
| `beginWrite(id, length, digest)` | 开启新一轮写入，返回单调递增的 `round` |
| `writeSegment(id, round, offset, data, digest?)` | 补交字节段；同段重试幂等去重，冲突改写抛 `InvalidWriteError` |
| `queryGaps(id)` | 返回当前轮次缺口列表，仅依赖元数据 |
| `read(id)` | 完整 sha256 校验后交付正文，损坏抛 `ArtifactCorruptError` |
| `readToFile(id, dest)` | 流式校验并写到目标文件 |
| `pruneNow(needBytes?)` | 手动触发回收 |
| `usage()` | 当前计费明细（completed / staging / unconfirmedTmp） |
| `list()` | 列出磁盘上仍保留的产物状态 |

错误类型：`CapacityExceededError`、`ArtifactNotFoundError`、`InvalidWriteError`、
`ArtifactCorruptError`、`ArtifactIncompleteError`（均导出）。

### 命令行

```bash
npx tsc -p tsconfig.json
node dist/cli.js begin <root> <capacityBytes> <stagingTtlMs> <id> <length> <digest>
node dist/cli.js write <root> <cap> <ttl> <id> <round> <offset> <segmentFile>
node dist/cli.js gaps  <root> <cap> <ttl> <id>
node dist/cli.js read  <root> <cap> <ttl> <id> <outFile>
node dist/cli.js usage <root> <cap> <ttl>
node dist/cli.js prune <root> <cap> <ttl> [needBytes]
```

## 磁盘布局

```
<root>/
├── state.json                  # 全局状态：每个标识的当前轮次号
├── locks/global.lock           # 跨进程互斥锁（硬链接原子占名）
├── reads/lease-*.json          # 读保护租约（pid + /proc starttime）
└── artifacts/<artifactId>/
    └── r0000000003/            # 轮次目录，轮次号单调递增、永不复用
        ├── meta.json           # 预期长度/摘要、已确认段索引、lastByteAt、lastReadAt
        ├── tmp/seg-*.tmp       # 已确认段的临时副本（每段一份，重试不重复）
        └── body.bin            # 收齐并校验通过后合并出的正文
```

## 设计要点与需求对照

**写入与接手**

- 每个段先写独立临时文件（`O_EXCL` + `fsync`），回读校验段摘要后才把索引记入
  `meta.json`（原子 rename 落盘）。已确认字节不可改写：区间冲突一律拒绝；
  完全相同的 offset/length/digest 重试只返回 `alreadyConfirmed`，不产生第二份副本。
- 原进程随时被 `SIGKILL`：已确认段和 meta 都在盘上，接手进程 `queryGaps` 即可
  继续。未确认的孤儿临时副本、中断的 body 合并文件在下次加锁时由 `reconcile()` 清理。
- 收齐后合并正文并做**整体 sha256 校验**，通过才翻转 `completedAt`；崩溃在合并
  中途可安全重放。整体摘要不符的产物永远不会进入可命中状态。
- `queryGaps` 只读当前轮次的单个 `meta.json`，重启后同样不扫全库、不重读正文。

**轮次隔离**

- `beginWrite` 使轮次号 +1 并写入 `state.json`。写入接口校验 `round === 当前轮次`，
  旧一轮的迟到请求直接抛 `InvalidWriteError`，无法污染新一轮；轮次号即使在旧目录
  被回收后也不复用。

**容量硬上限**

- 计费口径：完成正文 + 暂存已确认段 + 已写入但未确认的临时副本，**逐份临时副本
  计费**；稀疏空洞、已释放空间、元数据文件、仅内存中的校验缓冲不计入。
- 写入前检查 `当前用量 + 本段长度 <= capacityBytes`，不足先回收；分段刚好占满
  额度时，合并阶段删除段副本与生成正文等量替换，净用量不变，产物仍能完成提交。
- 回收后仍放不下则抛 `CapacityExceededError`，本段在落盘前被拒绝，不留垃圾。

**回收顺序**

1. 超过 `stagingTtlMs` 未收到新字节的暂存轮次（最久没动的先回收）；
2. 仍不足时，完成产物按**上次成功读取时间**从旧到新（LRU）回收。

保留期内的暂存、持有活跃读租约的产物不会被回收。读租约记录 pid 与
`/proc/<pid>/stat` 的 starttime：读进程异常退出后，下次回收自动识别并解除保护
（不发信号，pid 复用也不会误判）。

**并发模型**

- 所有变更操作在同一把跨进程锁下串行。锁采用 `link(2)` 硬链接原子占名，
  持有者死亡后由等待者凭 `/proc` 的 pid+starttime 精确确认死亡再接管，
  避免 `kill(pid,0)` 在共享 PID 命名空间下的误判；同进程内再用 Promise 队列串行化。
- 读取在锁外进行，仅开始/结束时短暂持锁登记租约，因此多进程可并行读同一产物，
  且每次读取都独立完整校验。

## 平台说明

锁的陈旧判定依赖 Linux 的 `/proc`（本项目目标平台为 Linux）。其余逻辑均为
Node 标准库，Node >= 20 可用。
