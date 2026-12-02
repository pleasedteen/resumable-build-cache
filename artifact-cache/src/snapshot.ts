import type {
  BuildSnapshotManifest,
  SnapshotMember,
  SnapshotMemberRef,
} from './model.js';
import { InvalidSnapshotError } from './errors.js';

/** 构建名 / 产物标识共用的安全字符集（与 ArtifactCache.validateId 一致）。 */
export const NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

/** 校验构建名（同时作为 builds/ 下的路径段）。 */
export function validateBuildName(buildName: string): void {
  if (typeof buildName !== 'string' || !NAME_PATTERN.test(buildName)) {
    throw new InvalidSnapshotError(
      `非法构建名：${String(buildName)}（允许字母数字、点、下划线、连字符，最长 128）`,
    );
  }
}

/**
 * 校验并归一化发布成员列表：
 * 必须是非空数组；每个成员指定合法产物标识与正整数轮次；
 * 同一产物在一版中只能出现一个轮次（整组是“一组轮次”而非同产物多版本）。
 */
export function normalizeSnapshotMembers(input: unknown): SnapshotMemberRef[] {
  if (!Array.isArray(input) || input.length === 0) {
    throw new InvalidSnapshotError('快照成员列表必须是非空数组');
  }
  const seen = new Set<string>();
  const out: SnapshotMemberRef[] = [];
  for (const raw of input) {
    const m = raw as Partial<SnapshotMemberRef> | null;
    if (!m || typeof m.artifactId !== 'string' || !NAME_PATTERN.test(m.artifactId)) {
      throw new InvalidSnapshotError(`非法快照成员：${JSON.stringify(raw)}`);
    }
    if (!Number.isInteger(m.round) || (m.round as number) <= 0) {
      throw new InvalidSnapshotError(
        `快照成员 ${m.artifactId} 的 round 必须是正整数`,
      );
    }
    if (seen.has(m.artifactId)) {
      throw new InvalidSnapshotError(
        `快照组内产物 ${m.artifactId} 重复：同一产物在一个版本中只能指定一个轮次`,
      );
    }
    seen.add(m.artifactId);
    out.push({ artifactId: m.artifactId, round: m.round as number });
  }
  return out;
}

/**
 * 快照视图读取后端，由 {@link ArtifactCache} 实现。
 * 所有读取都按清单固定的 (artifactId, round, digest) 定位，
 * 不依赖 state.json 的“当前轮次”，因此重建/重新发布都不影响已打开的视图。
 */
export interface SnapshotReadBackend {
  /** 完整读取一个固定成员正文并做整体摘要校验，返回全部字节。 */
  readPinnedMember(member: SnapshotMember): Promise<Buffer>;
  /**
   * 完整读取并校验整个成员正文后，返回 [offset, offset+length) 切片；
   * 每次分块读取都重新完整校验正文。
   */
  readPinnedMemberRange(
    member: SnapshotMember,
    offset: number,
    length: number,
  ): Promise<Buffer>;
  /** 流式读取成员正文到目标文件，边读边做整体校验。 */
  readPinnedMemberToFile(member: SnapshotMember, destPath: string): Promise<void>;
  /** 删除本视图持有的整版读保护租约。 */
  releaseSnapshotLease(leaseId: string): Promise<void>;
}

/**
 * 一次成功打开的构建快照版本句柄。
 *
 * 生命周期与保护语义：
 *  - 打开时已在磁盘上登记覆盖该版全部成员的读租约，容量回收会跳过这些轮次；
 *  - 句柄持有不可变清单，之后同构建发布新版、同标识开启新轮次都不影响本句柄；
 *  - 可对该版选定成员分次读取（整份 / 区间分块 / 流式落盘），每次读取都完整校验；
 *  - 调用 {@link close} 主动解除保护；读进程退出或被 SIGKILL 后，
 *    租约由缓存的陈旧租约回收机制按 pid+starttime 确认死亡后自动解除。
 */
export class BuildSnapshotView {
  private closed = false;

  constructor(
    /** 本版不可变清单（成员固定到具体轮次与摘要）。 */
    readonly manifest: BuildSnapshotManifest,
    private readonly leaseId: string,
    private readonly backend: SnapshotReadBackend,
  ) {}

  /** 构建名。 */
  get buildName(): string {
    return this.manifest.buildName;
  }

  /** 该快照在构建内的单调版本号。 */
  get version(): number {
    return this.manifest.version;
  }

  /** 发布时间戳（毫秒）。 */
  get publishedAt(): number {
    return this.manifest.publishedAt;
  }

  /** 本版全部成员（只读快照）。 */
  get members(): readonly SnapshotMember[] {
    return this.manifest.members;
  }

  /** 句柄是否已关闭。 */
  get isClosed(): boolean {
    return this.closed;
  }

  /** 按产物标识取本版成员描述；不属于本版则抛 InvalidSnapshotError。 */
  member(artifactId: string): SnapshotMember {
    const m = this.manifest.members.find((x) => x.artifactId === artifactId);
    if (!m) {
      throw new InvalidSnapshotError(
        `构建 ${this.buildName} v${this.version} 不包含产物 ${artifactId}`,
      );
    }
    return m;
  }

  /**
   * 读取该版某个选定成员的完整正文。
   * 每次调用都重新完整计算 sha256 并比对清单摘要，损坏即抛 ArtifactCorruptError。
   */
  async read(artifactId: string): Promise<Buffer> {
    this.assertActive();
    return this.backend.readPinnedMember(this.member(artifactId));
  }

  /**
   * 分次读取正文的一个区间。
   * 与普通按偏移读取不同：库会先完整读取并校验整个正文（“每次都完整校验”），
   * 校验通过后才交付请求的切片；正文任何字节损坏都会让本次分块读取失败。
   */
  async readRange(
    artifactId: string,
    offset: number,
    length: number,
  ): Promise<Buffer> {
    this.assertActive();
    const m = this.member(artifactId);
    if (!Number.isInteger(offset) || offset < 0) {
      throw new InvalidSnapshotError('offset 必须是非负整数');
    }
    if (!Number.isInteger(length) || length <= 0) {
      throw new InvalidSnapshotError('length 必须是正整数');
    }
    if (offset + length > m.expectedLength) {
      throw new InvalidSnapshotError(
        `区间越界：[${offset}, ${offset + length}) 超出正文长度 ${m.expectedLength}`,
      );
    }
    return this.backend.readPinnedMemberRange(m, offset, length);
  }

  /** 流式把成员正文写到目标文件，读完整体摘要校验通过才算成功。 */
  async readToFile(artifactId: string, destPath: string): Promise<void> {
    this.assertActive();
    return this.backend.readPinnedMemberToFile(this.member(artifactId), destPath);
  }

  /**
   * 关闭句柄并释放整版读保护租约。重复调用幂等。
   * 注意：进程被强杀时来不及调用本方法，租约会在下次缓存操作时被
   * 陈旧租约回收逻辑清理，保护同样会解除。
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.backend.releaseSnapshotLease(this.leaseId);
  }

  private assertActive(): void {
    if (this.closed) {
      throw new Error(`构建快照视图 ${this.buildName} v${this.version} 已关闭`);
    }
  }
}
