# artifact-cache

本地持久化产物缓存，供**同一台机器上的多个独立构建进程**共用。支持乱序分段写入、
进程被强制结束后的字节级接手、写入轮次隔离、容量硬上限与分级回收，每次读取都做
完整摘要校验。纯 Node.js / TypeScript 实现，无原生编译依赖。

## 安装与测试

```bash
npm install
npm test          # 一条命令：编译并运行全部 34 个测试（实测约 2 秒，远低于 80 秒）
```

测试覆盖真实多进程场景（`tests/worker.ts` 是独立进程夹具，由父进程 SIGKILL）：

| 场景 | 测试文件 |
| --- | --- |
| 乱序写入、缺口查询、幂等去重、不可改写、摘要校验 | `tests/basic.test.ts` |
| 真实多进程接手、强杀、陈旧锁、并行读、轮次隔离、硬上限 | `tests/multiprocess.test.ts` |
| TTL 暂存回收、完成产物 LRU、读保护与租约释放、刚好占满额度、自动回收 | `tests/reclamation.test.ts` |
| 崩溃在各写入窗口、孤儿临时副本、跨进程正文损坏、逐份计费 | `tests/crash.test.ts` |
| 构建快照发布/版本替换、整组校验失败保留旧版、分次与分块完整校验、零额外计费、整版租约保护、未打开快照整版未命中 | `tests/snapshot.test.ts` |
| 快照发布切换中 SIGKILL（确定性窗口 + 随机窗口多代）、并发探针一致性、快照读进程被强杀后容量回收 | `tests/snapshot-multiprocess.test.ts` |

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
| `publishBuildSnapshot(build, members, opts?)` | 按构建名把一组**指定的已完成轮次**整组校验后一次发布为新版本；失败保留旧版 |
| `openBuildSnapshot(build, version?)` | 打开当前（或指定）快照版本，返回 `BuildSnapshotView` 并登记覆盖全版成员的读租约 |
| `readSnapshotMember(build, id, version?)` | 一次性打开→完整校验读取单个成员→关闭释放租约 |
| `pruneNow(needBytes?)` | 手动触发回收 |
| `usage()` | 当前计费明细（completed / staging / unconfirmedTmp） |
| `list()` | 列出磁盘上仍保留的产物状态 |

`BuildSnapshotView`（`openBuildSnapshot` 返回）的方法：

| 方法 | 说明 |
| --- | --- |
| `version` / `buildName` / `members` | 本版不可变清单（成员固定到 `artifactId + round + length + digest`） |
| `read(artifactId)` | 读取该版选定成员的完整正文，每次都完整 sha256 校验 |
| `readRange(artifactId, offset, length)` | **先完整读取并校验整个正文**，通过后返回区间切片；支持分次读取 |
| `readToFile(artifactId, dest)` | 流式完整校验并落盘 |
| `close()` | 释放覆盖全版成员的读保护租约（重复调用幂等） |

错误类型：`CapacityExceededError`、`ArtifactNotFoundError`、`InvalidWriteError`、
`ArtifactCorruptError`、`ArtifactIncompleteError`（均导出）；快照另有
`BuildSnapshotError`、`InvalidSnapshotError`、`SnapshotNotFoundError`
（构建从未发布）、`SnapshotUnavailableError`（整版有成员被回收/缺失，
错误对象带 `buildName/version/missingMembers`）。

### 构建快照（Build Snapshot）

把“一次构建产出的一组产物轮次”按**构建名**发布为一个不可变版本，供下游
Node.js 调用方整组打开、分次读取：

```ts
import { ArtifactCache } from 'artifact-cache';

const cache = await ArtifactCache.open({ root: '/var/lib/my-build-cache', capacityBytes: 512 << 20, stagingTtlMs: 30 * 60_000 });

// 构建进程已经把 web@r3、data@r7 两个【已完成】轮次写入缓存。
// 发布是整组事务：逐项核对轮次存在、已完成、正文完整 sha256；
// 任一成员失败都会抛错，current 指针不动，线上仍是旧版。
const snap = await cache.publishBuildSnapshot('release-2026-12-02', [
  { artifactId: 'web', round: 3 },
  { artifactId: 'data', round: 7 },
]);
console.log(snap.version); // 该构建内单调递增的版本号，永不复用

// 下游打开当前版：打开即登记一个覆盖 web+data 全部成员的读保护租约。
const view = await cache.openBuildSnapshot('release-2026-12-02');
view.version;            // 2
view.members;            // [{ artifactId:'web', round:3, expectedLength, expectedDigest }, ...]

// 打开后可分次读取该版选定正文；句柄固定在发布时的轮次上，
// 之后同标识重建出新轮次、同构建发布新版，都不影响本句柄。
const web = await view.read('web');                 // 整份，每次完整校验
const chunk = await view.readRange('data', 0, 4096); // 分块：仍整文校验后给切片
await view.readToFile('web', '/tmp/web.tar');        // 流式校验落盘

// 读完关闭，解除全版保护；不 close 也没关系——读进程退出或被 SIGKILL 后，
// 租约凭 pid + /proc starttime 被下次缓存操作识别为陈旧并清除。
await view.close();
```

快照的关键语义与实现对照：

- **整组验证、失败保留原版**：验证与版本号分配在同一把跨进程锁内、任何落盘
  切换之前完成；新版本清单先原子写入 `builds/<name>/versions/v<N>.json`，
  再用一次原子 rename 替换 `builds/<name>/current.json` 指针（唯一切换点）。
- **强杀切换的读者不变量**：指针文件始终是“临时文件 + fsync + rename”的
  完整文件，发布进程在切换途中被 `SIGKILL`，新读者只能读到完整的旧版指针
  或完整的新版指针；被强杀留下的陈旧全局锁由等待者按 pid+starttime 确认
  死亡后接管，孤儿版本清单占用的版本号永不复用。
- **分次读取、每次完整校验**：`read` / `readRange` / `readToFile` 都按清单
  固定的摘要重新完整校验正文（`readRange` 也会哈希整个正文而非只校验切片），
  正文损坏一律抛 `ArtifactCorruptError`，读取失败。
- **复用正文、共享硬额度**：快照不复制 `body.bin`，计费口径与 `usage()` 完全
  不变（清单/租约是元数据不计费），快照成员就是普通完成产物，参与同一容量
  硬上限与 TTL/LRU 回收。
- **打开保护整版、退出/强杀解除**：一个快照租约文件的 `artifactIds` 列出
  全版成员，回收时逐个匹配跳过；`close()` 立即删租约，进程死亡后由
  `reconcile()` 的陈旧租约回收自动解除。
- **未打开快照的整版未命中**：从未打开过的快照没有租约保护，其成员轮次一旦
  被容量回收，之后 `openBuildSnapshot(build)`（或指定版本）会因任一成员
  缺失而抛 `SnapshotUnavailableError`——整版不可打开，不会交付残缺组合。

### 命令行

```bash
npx tsc -p tsconfig.json
node dist/cli.js begin <root> <capacityBytes> <stagingTtlMs> <id> <length> <digest>
node dist/cli.js write <root> <cap> <ttl> <id> <round> <offset> <segmentFile>
node dist/cli.js gaps  <root> <cap> <ttl> <id>
node dist/cli.js read  <root> <cap> <ttl> <id> <outFile>
node dist/cli.js usage <root> <cap> <ttl>
node dist/cli.js prune <root> <cap> <ttl> [needBytes]
# 构建快照：membersJson 为 [{"artifactId":"web","round":3}, ...]
node dist/cli.js snap-publish <root> <cap> <ttl> <build> <membersJson>
node dist/cli.js snap-show    <root> <cap> <ttl> <build> [version]
node dist/cli.js snap-read    <root> <cap> <ttl> <build> <memberId> <outFile> [version]
```

## 磁盘布局

```
<root>/
├── state.json                  # 全局状态：每个标识的当前轮次号
├── locks/global.lock           # 跨进程互斥锁（硬链接原子占名）
├── reads/lease-*.json          # 单产物读保护租约（pid + /proc starttime）
├── reads/snap-lease-*.json     # 构建快照整版租约（artifactIds 覆盖全版成员）
├── builds/<buildName>/
│   ├── current.json            # 当前版本指针 { buildName, version }（原子 rename 切换）
│   └── versions/
│       └── v0000000002.json    # 不可变快照清单：成员固定到 artifactId+round+摘要
└── artifacts/<artifactId>/
    └── r0000000003/            # 轮次目录，轮次号单调递增、永不复用
        ├── meta.json           # 预期长度/摘要、已确认段索引、lastByteAt、lastReadAt
        ├── tmp/seg-*.tmp       # 已确认段的临时副本（每段一份，重试不重复）
        └── body.bin            # 收齐并校验通过后合并出的正文（快照直接复用，不复制）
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
