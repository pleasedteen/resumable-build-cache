import {
  mkdirSync,
  openSync,
  closeSync,
  writeFileSync,
  readFileSync,
  unlinkSync,
  linkSync,
  existsSync,
} from 'node:fs';
import { dirname } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { TimeoutError, randomSuffix } from './util.js';

interface LockRecord {
  /** 持有者 pid。 */
  pid: number;
  /** 每次获取锁生成的唯一令牌，区分不同持锁周期。 */
  token: string;
  /** 进程启动时间（时钟滴答），配合 pid 防止 pid 复用误判。 */
  starttime: number;
  acquiredAt: number;
}

/**
 * 跨进程互斥锁（纯 JS、无原生依赖）。
 *
 * 机制：
 *  1. 每个等待者把自己的记录写到独立临时文件；
 *  2. 用 link(2) 原子地把临时文件硬链接到锁路径——硬链接目标已存在时
 *     原子失败，因此同一时刻只有一个进程能“占名”成功；
 *  3. 占名失败时读取持有者记录，通过 /proc/<pid>/stat 的 starttime 判断
 *     对方是否还活着（不发信号；pid 复用也会因 starttime 不同而被识别）；
 *  4. 持有者被 SIGKILL 后，下一个等待者确认其死亡，原子删除陈旧锁后
 *     在下一轮重新 link 抢占；
 *  5. 同进程内用 Promise 队列串行化，协程不互相抢锁。
 */
export class FileLock {
  private queue: Promise<unknown> = Promise.resolve();

  constructor(public readonly path: string) {
    mkdirSync(dirname(path), { recursive: true });
  }

  /** 在锁保护下执行 fn，无论成功与否都释放锁；fn 的返回值原样返回。 */
  async withLock<T>(fn: () => Promise<T> | T, timeoutMs = 30_000): Promise<T> {
    // 释放也串进队列：保证同进程临界区严格一个接一个。
    const run = this.queue.then(() => this.acquire(timeoutMs));
    this.queue = run.then(
      () => undefined,
      () => undefined,
    );
    const release = await run;
    try {
      return await fn();
    }
    finally {
      release();
    }
  }

  private async acquire(timeoutMs: number): Promise<() => void> {
    const deadline = Date.now() + timeoutMs;
    const record: LockRecord = {
      pid: process.pid,
      token: randomSuffix() + Date.now().toString(36),
      starttime: readProcessStarttime(process.pid),
      acquiredAt: Date.now(),
    };
    const claimFile = `${this.path}.claim-${record.token}`;
    const fd = openSync(claimFile, 'wx');
    try {
      writeFileSync(fd, JSON.stringify(record));
    } finally {
      closeSync(fd);
    }

    let backoff = 5;
    try {
      for (;;) {
        // 原子占名：link 目标存在则 EEXIST。
        try {
          linkSync(claimFile, this.path);
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code !== 'EEXIST') throw e;
          if (this.holderIsStale()) {
            // 只有确认持有者已死亡才删除；删除后下一轮重新 link 抢占，
            // 即便多等待者同时删锁，也只会有一个 link 成功。
            try {
              unlinkSync(this.path);
            } catch {
              /* 被别的等待者抢先，继续轮询 */
            }
          }
          if (Date.now() >= deadline) {
            throw new TimeoutError(`获取锁超时：${this.path}`);
          }
          await delay(backoff);
          backoff = Math.min(backoff * 2, 100);
          continue;
        }
        // 占名成功。再次确认锁内容确实是自己（防御极端竞态）。
        let mine = false;
        try {
          const got = JSON.parse(readFileSync(this.path, 'utf8')) as LockRecord;
          mine = got.token === record.token;
        } catch {
          mine = false;
        }
        if (mine) {
          let released = false;
          return () => {
            if (released) return;
            released = true;
            try {
              // 只删除仍属于自己的锁，绝不删掉别人的新锁。
              const got = JSON.parse(readFileSync(this.path, 'utf8')) as LockRecord;
              if (got.token === record.token) unlinkSync(this.path);
            } catch {
              /* 锁文件已不存在即可 */
            }
            try {
              unlinkSync(claimFile);
            } catch {
              /* 无害 */
            }
          };
        }
        // 理论上 link 成功内容必为自己；走到这里说明被外部干预，重试。
        await delay(backoff);
      }
    } catch (e) {
      try {
        unlinkSync(claimFile);
      } catch {
        /* 无害 */
      }
      throw e;
    }
  }

  /** 读取锁文件并判断持有者是否已死亡（pid + starttime 双重确认）。 */
  private holderIsStale(): boolean {
    let rec: LockRecord;
    try {
      rec = JSON.parse(readFileSync(this.path, 'utf8')) as LockRecord;
    } catch {
      return true; // 内容损坏的锁文件按陈旧处理
    }
    if (rec.pid === process.pid) return false; // 本进程不会判自己陈旧
    return !isProcessAlive(rec.pid, rec.starttime);
  }
}

/** 读取 /proc/<pid>/stat 的第 22 列（进程启动时间，单位时钟滴答）。 */
export function readProcessStarttime(pid: number): number {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
    // comm 字段可能含空格和括号，从最后一个 ')' 之后切分。
    const afterComm = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
    // afterComm[0] 是第 3 列 state，因此第 22 列 starttime 下标为 19。
    return Number(afterComm[19] ?? -1);
  } catch {
    return -1;
  }
}

/**
 * 判活：/proc/<pid> 存在且 starttime 与锁记录一致才算存活。
 * 进程死亡后 pid 即使被复用，starttime 也必然不同。
 */
export function isProcessAlive(pid: number, starttime: number): boolean {
  if (!existsSync(`/proc/${pid}`)) return false;
  const current = readProcessStarttime(pid);
  if (current < 0) return false;
  return current === starttime;
}
