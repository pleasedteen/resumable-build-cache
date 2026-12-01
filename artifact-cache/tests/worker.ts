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
 */
import { ArtifactCache } from '../src/index.js';
import { sha256 } from '../src/util.js';

interface Command {
  op: string;
  [key: string]: unknown;
}

let cache: ArtifactCache | null = null;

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
