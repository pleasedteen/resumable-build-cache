import { createHash } from 'node:crypto';

/** 对一段缓冲计算 sha256，返回十六进制摘要。 */
export function sha256(data: Buffer): string {
  return createHash('sha256').update(data).digest('hex');
}

/** 把数值毫秒时间戳转为文件名/目录名安全的定长字符串。 */
export function tsName(ms: number): string {
  return ms.toString(36).padStart(11, '0');
}

/** 解析 tsName 生成的时间戳。 */
export function parseTsName(name: string): number {
  return parseInt(name, 36);
}

/** 确保 err 是 Error 实例。 */
export function toError(e: unknown): Error {
  return e instanceof Error ? e : new Error(String(e));
}

/** 带超时地等待一个 Promise，超时后以 TimeoutError 拒绝（不取消原任务）。 */
export class TimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'TimeoutError';
  }
}

export function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const t = setTimeout(() => reject(new TimeoutError(`${label} 超过 ${ms}ms`)), ms);
    p.then(
      (v) => {
        clearTimeout(t);
        resolve(v);
      },
      (e) => {
        clearTimeout(t);
        reject(e);
      },
    );
  });
}

/** 随机十六进制后缀，用于临时文件/目录命名。 */
export function randomSuffix(): string {
  return Math.random().toString(16).slice(2, 10) + process.pid.toString(36);
}

/** 字节数人类可读格式。 */
export function formatBytes(n: number): string {
  if (n < 1024) return `${n}B`;
  const units = ['KB', 'MB', 'GB', 'TB'];
  let v = n / 1024;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(2)}${units[i]}`;
}
