/**
 * 多进程测试夹具：独立的 worker 进程入口。
 *
 * 父进程通过 stdin 逐行发送 JSON 命令，worker 把每条结果以
 * `{"ok":...}` / `{"error":{name,message}}` 的单行 JSON 写回 stdout。
 * 父进程可以随时 SIGKILL 本进程，模拟真实的强制退出。
 *
 * 命令：
 *   {op:"open", root, capacityBytes, stagingTtlMs}
 *   {op:"begin", id, length, digest}
 *   {op:"gaps", id}
 *   {op:"write", id, round, offset, b64, digest?}
 *   {op:"read", id}            -> 返回 {b64}
 *   {op:"readSlow", id, holdMs}  拿到读租约后阻塞 holdMs 再校验返回
 *   {op:"holdLock", ms}        持有全局锁 ms（测试锁竞争）
 *   {op:"usage"} / {op:"list"} / {op:"prune", need?}
 *   {op:"ping"} / {op:"close"}
 *
 * 构建快照：
 *   {op:"snapPublish", build, members:[{artifactId,round}], holdBeforePointerMs?}
 *   {op:"snapHold", build, holdMs, version?}          打开整版并持有租约后回复 holding，再睡眠
 *   {op:"snapReadAll", build, version?}              打开当前版，逐个成员完整读取后关闭
 *   {op:"snapProbe", build, iterations}              循环打开/读全成员/关闭，返回每次采样
 *   {op:"snapPin", build, version?}                  跨命令保持一个打开的快照句柄
 *   {op:"snapPinnedRead", ids?}                       读取已 pin 句柄的成员（默认全部）
 *   {op:"snapPinnedClose"}                            关闭 pin 的句柄并释放租约
 */
import { ArtifactCache } from '../src/index.js';
import type { BuildSnapshotView, SnapshotMemberRef } from '../src/index.js';
import { sha256 } from '../src/util.js';

interface Command {
  op: string;
  [key: string]: unknown;
}

let cache: ArtifactCache | null = null;
/** snapHold 期间保持引用，防止句柄被回收（保护本身由租约文件承载）。 */
let heldSnapshot: BuildSnapshotView | null = null;
/** snapPin 跨命令持有的快照句柄：用于验证他进程发布新版后旧句柄仍固定旧版。 */
let pinnedSnapshot: BuildSnapshotView | null = null;

function reply(value: unknown): void {
  process.stdout.write(JSON.stringify(value) + '\n');
}

async function handle(cmd: Command): Promise<void> {
  switch (cmd.op) {
    case 'open':
      cache = await ArtifactCache.open({
        root: cmd.root as string,
        capacityBytes: cmd.capacityBytes as number,
        stagingTtlMs: cmd.stagingTtlMs as number,
      });
      reply({ ok: true });
      return;
    case 'close':
      cache?.close();
      reply({ ok: true });
      return;
    case 'ping':
      reply({ ok: true, pong: Date.now() });
      return;
    case 'begin':
      reply({ ok: await cache!.beginWrite(cmd.id as string, cmd.length as number, cmd.digest as string) });
      return;
    case 'gaps':
      reply({ ok: await cache!.queryGaps(cmd.id as string) });
      return;
    case 'write': {
      const data = Buffer.from(cmd.b64 as string, 'base64');
      reply({
        ok: await cache!.writeSegment(
          cmd.id as string,
          cmd.round as number,
          cmd.offset as number,
          data,
          (cmd.digest as string | undefined) ?? sha256(data),
        ),
      });
      return;
    }
    case 'read': {
      const data = await cache!.read(cmd.id as string);
      reply({ ok: { b64: data.toString('base64'), length: data.length } });
      return;
    }
    case 'readSlow': {
      // 先通过 beginRead 拿到读租约并回复 holding，再保持读窗口；
      // 父进程看到 holding 即可确信租约文件已落盘，随后 SIGKILL 本进程。
      const c = cache! as unknown as {
        beginRead(id: string): Promise<{
          meta: unknown;
          leaseId: string;
          bodyPath: string;
        }>;
      };
      const ctx = await c.beginRead(cmd.id as string);
      reply({ ok: { holding: true, leaseId: ctx.leaseId } });
      await new Promise((r) => setTimeout(r, cmd.holdMs as number));
      reply({ ok: { released: true } });
      return;
    }
    case 'usage':
      reply({ ok: await cache!.usage() });
      return;
    case 'list':
      reply({ ok: await cache!.list() });
      return;
    case 'prune':
      reply({ ok: await cache!.pruneNow((cmd.need as number | undefined) ?? 0) });
      return;
    case 'holdLock': {
      const c = cache!;
      const lock = (c as unknown as { lock: { withLock<T>(f: () => Promise<T>): Promise<T> } }).lock;
      await lock.withLock(() => new Promise((r) => setTimeout(r, cmd.ms as number)));
      reply({ ok: true });
      return;
    }
    case 'snapPublish': {
      const members = cmd.members as SnapshotMemberRef[];
      const holdMs = cmd.holdBeforePointerMs as number | undefined;
      const manifest = await cache!.publishBuildSnapshot(
        cmd.build as string,
        members,
        holdMs
          ? {
              // 确定性切换窗口：清单已落盘、指针未翻转，持锁睡眠后再切换。
              beforeSwitch: () => new Promise((r) => setTimeout(r, holdMs)),
            }
          : undefined,
      );
      reply({ ok: manifest });
      return;
    }
    case 'snapHold': {
      // 打开快照建立覆盖全版成员的租约，回复 holding 后保持句柄与睡眠；
      // 父进程看到 holding 即可确信租约文件已落盘，随后可 SIGKILL 本进程。
      const version = (cmd.version as number | undefined) ?? undefined;
      const view = await cache!.openBuildSnapshot(cmd.build as string, version);
      heldSnapshot = view;
      reply({
        ok: {
          holding: true,
          version: view.version,
          artifactIds: view.members.map((m) => m.artifactId),
        },
      });
      await new Promise((r) => setTimeout(r, cmd.holdMs as number));
      await view.close();
      heldSnapshot = null;
      reply({ ok: { released: true } });
      return;
    }
    case 'snapReadAll': {
      const version = (cmd.version as number | undefined) ?? undefined;
      const view = await cache!.openBuildSnapshot(cmd.build as string, version);
      try {
        const members = [];
        for (const m of view.members) {
          const data = await view.read(m.artifactId);
          members.push({
            artifactId: m.artifactId,
            round: m.round,
            length: data.length,
            b64: data.toString('base64'),
          });
        }
        reply({ ok: { build: view.buildName, version: view.version, members } });
      } finally {
        await view.close();
      }
      return;
    }
    case 'snapProbe': {
      const iterations = (cmd.iterations as number) ?? 10;
      const samples: Array<{
        version: number;
        members: Array<{ id: string; b64: string }>;
      }> = [];
      for (let i = 0; i < iterations; i++) {
        const view = await cache!.openBuildSnapshot(cmd.build as string);
        try {
          const members: Array<{ id: string; b64: string }> = [];
          for (const m of view.members) {
            const data = await view.read(m.artifactId); // 每次完整校验
            members.push({ id: m.artifactId, b64: data.toString('base64') });
          }
          samples.push({ version: view.version, members });
        } finally {
          await view.close();
        }
      }
      reply({ ok: { samples } });
      return;
    }
    case 'snapPin': {
      // 跨命令保持打开的快照句柄（不关闭、不睡眠），后续用 snapPinnedRead 读取。
      if (pinnedSnapshot) await pinnedSnapshot.close().catch(() => undefined);
      const version = (cmd.version as number | undefined) ?? undefined;
      pinnedSnapshot = await cache!.openBuildSnapshot(cmd.build as string, version);
      reply({
        ok: {
          pinned: true,
          version: pinnedSnapshot.version,
          members: pinnedSnapshot.members.map((m) => ({
            artifactId: m.artifactId,
            round: m.round,
          })),
        },
      });
      return;
    }
    case 'snapPinnedRead': {
      if (!pinnedSnapshot) throw new Error('没有已 pin 的快照句柄');
      const ids = (cmd.ids as string[] | undefined) ?? pinnedSnapshot.members.map((m) => m.artifactId);
      const members = [];
      for (const id of ids) {
        const data = await pinnedSnapshot.read(id);
        members.push({ id, b64: data.toString('base64'), length: data.length });
      }
      reply({ ok: { version: pinnedSnapshot.version, members } });
      return;
    }
    case 'snapPinnedClose': {
      await pinnedSnapshot?.close().catch(() => undefined);
      pinnedSnapshot = null;
      reply({ ok: { closed: true } });
      return;
    }
    default:
      throw new Error(`worker 不支持的命令：${cmd.op}`);
  }
}

let buffer = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', async (chunk: string) => {
  buffer += chunk;
  let idx: number;
  while ((idx = buffer.indexOf('\n')) >= 0) {
    const line = buffer.slice(0, idx).trim();
    buffer = buffer.slice(idx + 1);
    if (!line) continue;
    try {
      await handle(JSON.parse(line) as Command);
    } catch (e) {
      const err = e as Error;
      reply({ error: { name: err.name, message: err.message } });
    }
  }
});
process.stdin.on('end', () => {
  cache?.close();
  process.exit(0);
});
