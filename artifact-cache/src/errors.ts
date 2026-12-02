/** 缓存相关错误的公共基类。 */
export class CacheError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CacheError';
  }
}

/** 空间不足且回收后仍无法满足写入。 */
export class CapacityExceededError extends CacheError {
  constructor(
    public readonly requested: number,
    public readonly capacity: number,
    public readonly available: number,
  ) {
    super(`容量不足：需要 ${requested} 字节，硬上限 ${capacity}，最多可腾出 ${available}`);
    this.name = 'CapacityExceededError';
  }
}

/** 产物标识没有任何轮次（或活动轮次）可写入/查询。 */
export class ArtifactNotFoundError extends CacheError {
  constructor(public readonly artifactId: string, activeOnly = false) {
    super(`产物 ${artifactId} ${activeOnly ? '没有活动的写入轮次' : '不存在'}`);
    this.name = 'ArtifactNotFoundError';
  }
}

/** 写入参数非法（越界、轮次已回收、摘要算法不支持等）。 */
export class InvalidWriteError extends CacheError {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidWriteError';
  }
}

/** 读取时整体摘要校验失败，正文已损坏。 */
export class ArtifactCorruptError extends CacheError {
  constructor(
    public readonly artifactId: string,
    public readonly expectedDigest: string,
    public readonly actualDigest: string,
  ) {
    super(`产物 ${artifactId} 正文损坏：期望摘要 ${expectedDigest}，实际 ${actualDigest}`);
    this.name = 'ArtifactCorruptError';
  }
}

/** 产物尚未收齐，无法按完成产物读取。 */
export class ArtifactIncompleteError extends CacheError {
  constructor(
    public readonly artifactId: string,
    public readonly missingBytes: number,
  ) {
    super(`产物 ${artifactId} 尚未收齐，还缺 ${missingBytes} 字节`);
    this.name = 'ArtifactIncompleteError';
  }
}

/** 构建快照相关错误的公共基类。 */
export class BuildSnapshotError extends CacheError {
  constructor(message: string) {
    super(message);
    this.name = 'BuildSnapshotError';
  }
}

/** 构建名从未发布过任何快照版本（当前指针不存在）。 */
export class SnapshotNotFoundError extends BuildSnapshotError {
  constructor(public readonly buildName: string) {
    super(`构建快照 ${buildName} 不存在：尚未发布任何版本`);
    this.name = 'SnapshotNotFoundError';
  }
}

/**
 * 打开快照时整版未命中：清单指向的版本中至少一个成员轮次已被容量回收
 * （或轮次/正文缺失）。快照是整组语义，任一成员不可用则整版不可打开，
 * 不会交付残缺版本。
 */
export class SnapshotUnavailableError extends BuildSnapshotError {
  constructor(
    public readonly buildName: string,
    public readonly version: number | null,
    public readonly missingMembers: string[],
  ) {
    const v = version === null ? '' : ` v${version}`;
    super(
      `构建快照 ${buildName}${v} 整版未命中：以下成员轮次缺失或已被回收（${missingMembers.join(
        '、',
      )}）`,
    );
    this.name = 'SnapshotUnavailableError';
  }
}

/** 快照发布/打开参数非法（构建名、成员列表、版本号等）。 */
export class InvalidSnapshotError extends BuildSnapshotError {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidSnapshotError';
  }
}
