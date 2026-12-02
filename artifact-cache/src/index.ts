export { ArtifactCache } from './cache.js';
export type {
  CacheOptions,
  StartedRound,
  Gap,
  GapStatus,
  WriteResult,
  ArtifactInfo,
  UsageBreakdown,
  ReapResult,
  PublishSnapshotOptions,
} from './cache.js';
export { BuildSnapshotView } from './snapshot.js';
// 句柄的常用别名，方便不同调用风格按名导入。
export { BuildSnapshotView as BuildSnapshot } from './snapshot.js';
export { BuildSnapshotView as SnapshotView } from './snapshot.js';
export type { SnapshotReadBackend } from './snapshot.js';
export type {
  BuildSnapshotManifest,
  BuildPointer,
  SnapshotMember,
  SnapshotMemberRef,
  SnapshotLeaseRecord,
} from './model.js';
export {
  CacheError,
  CapacityExceededError,
  ArtifactNotFoundError,
  InvalidWriteError,
  ArtifactCorruptError,
  ArtifactIncompleteError,
  BuildSnapshotError,
  SnapshotNotFoundError,
  SnapshotUnavailableError,
  InvalidSnapshotError,
} from './errors.js';
// 快照错误基类的简短别名。
export { BuildSnapshotError as SnapshotError } from './errors.js';
export { sha256 } from './util.js';
