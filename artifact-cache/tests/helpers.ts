import { spawn, ChildProcessWithoutNullStreams } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';

const here = dirname(fileURLToPath(import.meta.url));
const workerPath = join(here, 'worker.js');

export interface WorkerReply {
  ok?: unknown;
  error?: { name: string; message: string };
}

/** 测试用独立进程：通过行分隔 JSON 与父进程通信，可被 SIGKILL。 */
export class TestWorker {
  private proc: ChildProcessWithoutNullStreams;
  private buf = '';
  private waiters: Array<(line: string) => void> = [];
  private dead = false;

  private static readonly live = new Set<TestWorker>();

  private constructor(proc: ChildProcessWithoutNullStreams) {
    this.proc = proc;
    proc.stdout.setEncoding('utf8');
    proc.stdout.on('data', (chunk: string) => {
      this.buf += chunk;
      let idx: number;
      while ((idx = this.buf.indexOf('\n')) >= 0) {
        const line = this.buf.slice(0, idx);
        this.buf = this.buf.slice(idx + 1);
        const w = this.waiters.shift();
        if (w) w(line);
      }
    });
    proc.on('exit', (code, signal) => {
      this.dead = true;
      TestWorker.live.delete(this);
      // 拒绝所有还在等回复的调用，避免永久挂起。
      const pending = this.waiters.splice(0);
      for (const w of pending) {
        w(`{"error":{"name":"WorkerExited","message":"worker 已退出 code=${code} signal=${signal}"}}`);
      }
    });
    TestWorker.live.add(this);
  }

  static start(): TestWorker {
    const proc = spawn(process.execPath, [workerPath], {
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    return new TestWorker(proc);
  }

  /** 兜底清理：杀掉所有仍存活的测试 worker。 */
  static killAll(): void {
    for (const w of [...TestWorker.live]) {
      try {
        w.kill();
      } catch {
        /* 已退出 */
      }
    }
    TestWorker.live.clear();
  }

  get pid(): number {
    return this.proc.pid!;
  }

  get isDead(): boolean {
    return this.dead;
  }

  /** 发一条命令并等待一行 JSON 回复。 */
  async call(cmd: Record<string, unknown>): Promise<WorkerReply> {
    if (this.dead) throw new Error('worker 已退出');
    this.proc.stdin.write(JSON.stringify(cmd) + '\n');
    const line = await new Promise<string>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('等待 worker 回复超时')), 15_000);
      this.waiters.push((l) => {
        clearTimeout(t);
        resolve(l);
      });
    });
    return JSON.parse(line) as WorkerReply;
  }

  /** 只发命令不等回复（配合 kill 使用）。 */
  send(cmd: Record<string, unknown>): void {
    this.proc.stdin.write(JSON.stringify(cmd) + '\n');
  }

  /** SIGKILL 强制结束，模拟构建进程被强杀。 */
  kill(): void {
    this.proc.kill('SIGKILL');
  }

  async gracefulStop(): Promise<void> {
    if (this.dead) return;
    this.proc.stdin.end();
    await new Promise<void>((resolve) => this.proc.on('exit', () => resolve()));
  }
}

/** 建一个空的临时缓存目录。 */
export function makeTempRoot(prefix = 'ac-test-'): string {
  return mkdtempSync(join(tmpdir(), prefix));
}

export function removeRoot(root: string): void {
  rmSync(root, { recursive: true, force: true });
}

/** 等待断言成立（轮询），超时抛错。 */
export async function waitUntil(
  pred: () => boolean,
  timeoutMs = 5_000,
  desc = '条件',
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (pred()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`等待超时：${desc}`);
}
