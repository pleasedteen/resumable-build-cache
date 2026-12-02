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
export const BUILDS_DIR = 'builds';
export const BUILD_CURRENT_FILE = 'current.json';
export const BUILD_VERSIONS_DIR = 'versions';
export const SNAPSHOT_MANIFEST_PREFIX = 'v';
/** 快照清单格式标识，便于将来演进与损坏识别。 */
export const SNAPSHOT_FORMAT = 'artifact-build-snapshot';
export const SNAPSHOT_SCHEMA_VERSION = 1;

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

// ============================================================== 构建快照

/** 发布快照时指定的一个已完成产物轮次引用。 */
export interface SnapshotMemberRef {
  /** 产物标识。 */
  artifactId: string;
  /** 明确指定的已完成轮次号（不是“当前轮次”的隐式指代）。 */
  round: number;
}

/** 快照清单中的一个成员：固定到具体轮次，并携带校验信息。 */
export interface SnapshotMember extends SnapshotMemberRef {
  /** 该轮次正文的预期长度（来自轮次 meta）。 */
  expectedLength: number;
  /** 该轮次正文的整体 sha256（来自轮次 meta，读取时每次完整校验）。 */
  expectedDigest: string;
}

/** 一个构建名的某一版快照清单：整组成员一次性发布、不可变。 */
export interface BuildSnapshotManifest {
  format: typeof SNAPSHOT_FORMAT;
  schemaVersion: number;
  /** 构建名（路径段）。 */
  buildName: string;
  /** 该构建内单调递增、永不复用的版本号。 */
  version: number;
  /** 发布时间（毫秒）。 */
  publishedAt: number;
  /** 本版选定的全部成员（同一产物在一版中至多一个轮次）。 */
  members: SnapshotMember[];
}

/** `builds/<name>/current.json` 原子切换指针：读者读到的要么旧版要么新版。 */
export interface BuildPointer {
  buildName: string;
  version: number;
}

/**
 * 快照打开后建立的整版读保护租约（位于 locks/reads/ 下）。
 * 一个租约覆盖该版全部成员产物标识；持有者进程死亡后由
 * pid + /proc starttime 双重确认并在下次回收时解除保护。
 */
export interface SnapshotLeaseRecord {
  /** 租约文件名（含 .json）。 */
  id: string;
  kind: 'build-snapshot';
  pid: number;
  /** 进程启动时间（时钟滴答），配合 pid 防复用误判。 */
  starttime: number;
  buildName: string;
  version: number;
  /** 本版全部成员的产物标识，回收时逐个匹配保护。 */
  artifactIds: string[];
  startedAt: number;
}

export function buildsRoot(root: string): string {
  return join(root, BUILDS_DIR);
}

export function buildDir(root: string, buildName: string): string {
  return join(buildsRoot(root), buildName);
}

export function buildCurrentPath(root: string, buildName: string): string {
  return join(buildDir(root, buildName), BUILD_CURRENT_FILE);
}

export function buildVersionsDir(root: string, buildName: string): string {
  return join(buildDir(root, buildName), BUILD_VERSIONS_DIR);
}

/** 快照版本清单路径，如 builds/release/versions/v0000000002.json。 */
export function snapshotManifestPath(root: string, buildName: string, version: number): string {
  return join(
    buildVersionsDir(root, buildName),
    `${SNAPSHOT_MANIFEST_PREFIX}${String(version).padStart(10, '0')}.json`,
  );
}

/** 从清单文件名解析版本号；非版本清单文件返回 null。 */
export function snapshotVersionFromFileName(fileName: string): number | null {
  const m = /^v(\d{10})\.json$/.exec(fileName);
  return m ? Number(m[1]) : null;
}
