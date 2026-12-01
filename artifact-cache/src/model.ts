import { join } from 'node:path';

/** 单个已确认字节段的持久化记录。 */
export interface StoredSegment {
  /** 段在正文中的起始偏移。 */
  offset: number;
  /** 段长度。 */
  length: number;
  /** 段内容的 sha256（提交时已校验）。 */
  digest: string;
  /** 落盘临时副本的文件名（位于轮次目录的 tmp/ 下）。 */
  file: string;
  /** 确认时间（毫秒时间戳）。 */
  confirmedAt: number;
}

/** 读保护租约：读取进行中的产物不能被容量回收。 */
export interface ReadLease {
  /** 租约 id，同时也是 locks/reads/ 下的文件名。 */
  id: string;
  pid: number;
  /** 产物标识。 */
  artifactId: string;
  /** 开始读取的时间。 */
  startedAt: number;
}

/** 一个写入轮次的元数据（每轮一个 meta.json）。 */
export interface RoundMeta {
  artifactId: string;
  /** 单调递增的轮次号，同一标识每开启新一轮写入 +1。 */
  round: number;
  /** 提交写入时声明的预期正文总长度。 */
  expectedLength: number;
  /** 提交写入时声明的整体 sha256。 */
  expectedDigest: string;
  createdAt: number;
  /** 最近一次收到新字节的时间，用于暂存超时回收。 */
  lastByteAt: number;
  /** 已确认段，按 offset 升序、互不重叠。 */
  segments: StoredSegment[];
  /** 已确认字节数（冗余计数，等于各段 length 之和）。 */
  confirmedBytes: number;
  /** 收齐并通过整体摘要校验的时间；非空表示该轮次已完成。 */
  completedAt: number | null;
  /** 完成产物最近一次成功读取（通过完整校验并交付）的时间。 */
  lastReadAt: number;
  /** 完成产物正文文件名（completed 时由各段合并生成）。 */
  bodyFile: string | null;
}

/** 缓存根目录下的全局状态。 */
export interface CacheState {
  /** 缓存布局版本号。 */
  version: number;
  /** 每个产物标识当前（最新）轮次号。 */
  currentRounds: Record<string, number>;
}

export const LAYOUT_VERSION = 1;
export const STATE_FILE = 'state.json';
export const META_FILE = 'meta.json';
export const TMP_DIR = 'tmp';
export const LOCKS_DIR = 'locks';
export const READS_DIR = 'reads';

/** 轮次目录名，如 r0000000003。 */
export function roundDirName(round: number): string {
  return `r${String(round).padStart(10, '0')}`;
}

export function artifactDir(root: string, artifactId: string): string {
  return join(root, 'artifacts', artifactId);
}

export function roundDir(root: string, artifactId: string, round: number): string {
  return join(artifactDir(root, artifactId), roundDirName(round));
}

export function roundTmpDir(root: string, artifactId: string, round: number): string {
  return join(roundDir(root, artifactId, round), TMP_DIR);
}

export function roundMetaPath(root: string, artifactId: string, round: number): string {
  return join(roundDir(root, artifactId, round), META_FILE);
}

export function statePath(root: string): string {
  return join(root, STATE_FILE);
}

export function lockPath(root: string): string {
  return join(root, LOCKS_DIR, 'global.lock');
}

export function readsDir(root: string): string {
  return join(root, READS_DIR);
}
