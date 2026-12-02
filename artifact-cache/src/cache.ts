import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  openSync,
  closeSync,
  fsyncSync,
  writeFileSync,
  renameSync,
  createReadStream,
  createWriteStream,
  statSync,
} from 'node:fs';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { FileLock, isProcessAlive, readProcessStarttime } from './lock.js';
import {
  BuildPointer,
  BuildSnapshotManifest,
  CacheState,
  LAYOUT_VERSION,
  SNAPSHOT_FORMAT,
  SNAPSHOT_SCHEMA_VERSION,
  SnapshotLeaseRecord,
  SnapshotMember,
  SnapshotMemberRef,
  buildCurrentPath,
  buildVersionsDir,
  lockPath,
  readsDir,
  roundDir,
  roundDirName,
  roundMetaPath,
  roundTmpDir,
  RoundMeta,
  StoredSegment,
  snapshotManifestPath,
  snapshotVersionFromFileName,
  statePath,
} from './model.js';
import { writeJsonAtomic, writeBufferAtomic } from './persistence.js';
import {
  ArtifactCorruptError,
  ArtifactIncompleteError,
  ArtifactNotFoundError,
  BuildSnapshotError,
  CapacityExceededError,
  InvalidSnapshotError,
  InvalidWriteError,
  SnapshotNotFoundError,
  SnapshotUnavailableError,
} from './errors.js';
import {
  BuildSnapshotView,
  normalizeSnapshotMembers,
  validateBuildName,
  type SnapshotReadBackend,
} from './snapshot.js';
import { randomSuffix, sha256 } from './util.js';

export interface CacheOptions {
  /** 缓存根目录（不存在会创建）。 */
  root: string;
  /** 容量硬上限（字节），按实际保留的正文/临时副本计算。 */
  capacityBytes: number;
  /** 暂存轮次多久没收到新字节即可被回收（毫秒）。 */
  stagingTtlMs: number;
}

export interface StartedRound {
  artifactId: string;
  round: number;
  expectedLength: number;
  expectedDigest: string;
}

export interface Gap {
  offset: number;
  length: number;
}

export interface GapStatus {
  artifactId: string;
  round: number;
  expectedLength: number;
  confirmedBytes: number;
  complete: boolean;
  /** 收齐且整体摘要校验通过（complete 一定为 true）。 */
  digestVerified: boolean;
  gaps: Gap[];
}

export interface WriteResult {
  round: number;
  /** true 表示该段此前已确认，本次为重试去重，没有重复落盘。 */
  alreadyConfirmed: boolean;
  confirmedBytes: number;
  complete: boolean;
  gaps: Gap[];
}

export interface ArtifactInfo {
  artifactId: string;
  round: number;
  complete: boolean;
  expectedLength: number;
  confirmedBytes: number;
  lastByteAt: number;
  lastReadAt: number | null;
  completedAt: number | null;
}

export interface UsageBreakdown {
  /** 计费总量：下面三项之和。 */
  total: number;
  /** 已完成产物正文。 */
  completed: number;
  /** 暂存轮次里已确认的字节段。 */
  staging: number;
  /** 已写入但尚未确认的临时副本。 */
  unconfirmedTmp: number;
}

export interface ReapResult {
  reclaimedBytes: number;
  reapedRounds: string[];
}

/** publishBuildSnapshot 的可选参数。 */
export interface PublishSnapshotOptions {
  /**
   * 测试/运维钩子：新版本清单已原子落盘、当前指针切换之前调用（仍持有全局锁）。
   * 用于确定性地制造“切换窗口内发布进程被强杀”的场景；生产调用方不需要。
   */
  beforeSwitch?: () => void | Promise<void>;
}

const BODY_FILE = 'body.bin';

/**
 * 多进程共享的本地持久化产物缓存。
 *
 * 所有变更性操作都在同一把跨进程文件锁下串行执行；读取在锁外进行，
 * 靠读租约文件防止正在读取的完成产物被回收。
 */
export class ArtifactCache implements SnapshotReadBackend {
  private readonly lock: FileLock;
  private state: CacheState;
  private closed = false;

  private constructor(public readonly options: CacheOptions) {
    if (!Number.isInteger(options.capacityBytes) || options.capacityBytes <= 0) {
      throw new TypeError('capacityBytes 必须是正整数');
    }
    if (!Number.isInteger(options.stagingTtlMs) || options.stagingTtlMs <= 0) {
      throw new TypeError('stagingTtlMs 必须是正整数');
    }
    mkdirSync(options.root, { recursive: true });
    mkdirSync(join(options.root, 'artifacts'), { recursive: true });
    mkdirSync(readsDir(options.root), { recursive: true });
    this.lock = new FileLock(lockPath(options.root));
    this.state = this.loadState();
  }

  /** 打开（必要时初始化）缓存，并清理上次进程异常退出留下的孤儿文件。 */
  static async open(options: CacheOptions): Promise<ArtifactCache> {
    const cache = new ArtifactCache(options);
    await cache.lock.withLock(() => cache.reconcile());
    return cache;
  }

  close(): void {
    this.closed = true;
  }

  // ============================================================== 公开 API

  /** 开启一轮新的写入，返回轮次号；轮次号在该标识上单调递增、永不复用。 */
  async beginWrite(
    artifactId: string,
    expectedLength: number,
    expectedDigest: string,
  ): Promise<StartedRound> {
    this.assertOpen();
    this.validateId(artifactId);
    if (!Number.isInteger(expectedLength) || expectedLength <= 0) {
      throw new InvalidWriteError('expectedLength 必须是正整数');
    }
    if (!/^[0-9a-f]{64}$/i.test(expectedDigest)) {
      throw new InvalidWriteError('expectedDigest 必须是 64 位十六进制 sha256');
    }
    return this.lock.withLock(() => {
      this.reconcile();
      const round = (this.state.currentRounds[artifactId] ?? 0) + 1;
      this.state.currentRounds[artifactId] = round;
      this.saveState();

      const now = Date.now();
      const meta: RoundMeta = {
        artifactId,
        round,
        expectedLength,
        expectedDigest: expectedDigest.toLowerCase(),
        createdAt: now,
        lastByteAt: now,
        segments: [],
        confirmedBytes: 0,
        completedAt: null,
        lastReadAt: 0,
        bodyFile: null,
      };
      mkdirSync(roundTmpDir(this.options.root, artifactId, round), { recursive: true });
      writeJsonAtomic(roundMetaPath(this.options.root, artifactId, round), meta);
      return { artifactId, round, expectedLength, expectedDigest: meta.expectedDigest };
    });
  }

  /**
   * 查询当前轮次的缺口。只读取该轮次的 meta.json，
   * 不扫全库、不重读正文，重启后同样廉价。
   */
  async queryGaps(artifactId: string): Promise<GapStatus> {
    this.assertOpen();
    this.validateId(artifactId);
    return this.lock.withLock(() => this.toGapStatus(this.loadCurrentMeta(artifactId)));
  }

  /**
   * 补交一个字节段。
   * @param digest 该段内容的 sha256；省略则由本函数计算。
   *               同 offset/length + 同 digest 的重试只保留一份副本。
   */
  async writeSegment(
    artifactId: string,
    round: number,
    offset: number,
    data: Buffer,
    digest?: string,
  ): Promise<WriteResult> {
    this.assertOpen();
    this.validateId(artifactId);
    if (!Number.isInteger(round) || round <= 0) {
      throw new InvalidWriteError('round 必须是正整数');
    }
    if (!Number.isInteger(offset) || offset < 0) {
      throw new InvalidWriteError('offset 必须是非负整数');
    }
    if (!Buffer.isBuffer(data) || data.length === 0) {
      throw new InvalidWriteError('data 必须是非空 Buffer');
    }
    const segDigest = (digest ?? sha256(data)).toLowerCase();
    if (!/^[0-9a-f]{64}$/.test(segDigest)) {
      throw new InvalidWriteError('段 digest 必须是 64 位十六进制 sha256');
    }

    return this.lock.withLock(async () => {
      this.reconcile();
      const meta = this.loadRoundMetaForWrite(artifactId, round);
      if (meta.completedAt !== null) {
        throw new InvalidWriteError(`产物 ${artifactId} 轮次 ${round} 已完成，不能再写入`);
      }
      const length = data.length;
      if (offset + length > meta.expectedLength) {
        throw new InvalidWriteError(
          `段越界：[${offset}, ${offset + length}) 超出预期长度 ${meta.expectedLength}`,
        );
      }

      // 与已确认段比较：完全重合且摘要相同 => 幂等去重；任何冲突 => 拒绝改写。
      const overlap = this.findOverlap(meta.segments, offset, length);
      if (overlap) {
        if (
          overlap.offset === offset &&
          overlap.length === length &&
          overlap.digest === segDigest
        ) {
          return {
            round,
            alreadyConfirmed: true,
            confirmedBytes: meta.confirmedBytes,
            complete: meta.completedAt !== null,
            gaps: this.computeGaps(meta),
          };
        }
        throw new InvalidWriteError(
          `区间 [${offset}, ${offset + length}) 与已确认段 [${overlap.offset}, ${
            overlap.offset + overlap.length
          }) 冲突：已确认的字节不能改写`,
        );
      }

      // 容量硬上限：不足则按策略回收，仍不足则明确拒绝（本段尚未落盘）。
      this.ensureCapacity(length);

      // 落盘临时副本（O_EXCL 防止同名覆盖），fsync 后回读校验摘要再确认。
      const tmpDir = roundTmpDir(this.options.root, artifactId, round);
      const fileName = `seg-${offset}-${randomSuffix()}.tmp`;
      const filePath = join(tmpDir, fileName);
      const fd = openSync(filePath, 'wx');
      try {
        writeFileSync(fd, data);
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      const onDisk = readFileSync(filePath);
      if (sha256(onDisk) !== segDigest) {
        rmSync(filePath, { force: true });
        throw new ArtifactCorruptError(artifactId, segDigest, sha256(onDisk));
      }

      const segment: StoredSegment = {
        offset,
        length,
        digest: segDigest,
        file: fileName,
        confirmedAt: Date.now(),
      };
      meta.segments.push(segment);
      meta.segments.sort((a, b) => a.offset - b.offset);
      meta.confirmedBytes += length;
      meta.lastByteAt = Date.now();
      writeJsonAtomic(roundMetaPath(this.options.root, artifactId, round), meta);

      if (meta.confirmedBytes === meta.expectedLength) {
        this.finalizeRound(meta);
      }
      return {
        round,
        alreadyConfirmed: false,
        confirmedBytes: meta.confirmedBytes,
        complete: meta.completedAt !== null,
        gaps: this.computeGaps(meta),
      };
    });
  }

  /** 读取完成产物：每次都完整校验 sha256 后才交付正文，损坏即失败。 */
  async read(artifactId: string): Promise<Buffer> {
    this.assertOpen();
    this.validateId(artifactId);
    const ctx = await this.beginRead(artifactId);
    try {
      const data = readFileSync(ctx.bodyPath);
      this.verifyBody(ctx.meta, data);
      await this.finishRead(ctx.meta, ctx.leaseId);
      return data;
    } catch (e) {
      await this.abandonRead(ctx.leaseId);
      throw e;
    }
  }

  /** 流式读取到目标文件，边读边算摘要，读完整体校验通过才算成功。 */
  async readToFile(artifactId: string, destPath: string): Promise<void> {
    this.assertOpen();
    this.validateId(artifactId);
    const ctx = await this.beginRead(artifactId);
    try {
      const hash = createHash('sha256');
      const source = createReadStream(ctx.bodyPath);
      const sink = createWriteStream(destPath);
      // 数据同时喂给摘要器和文件流：pipe 负责背压与落盘，
      // hash 在每个 data 事件上同步更新。
      source.on('data', (chunk: string | Buffer) => hash.update(chunk));
      await new Promise<void>((resolve, reject) => {
        source.on('error', reject);
        sink.on('error', reject);
        sink.on('finish', resolve);
        source.pipe(sink);
      });
      const actual = hash.digest('hex');
      if (actual !== ctx.meta.expectedDigest) {
        throw new ArtifactCorruptError(ctx.meta.artifactId, ctx.meta.expectedDigest, actual);
      }
      await this.finishRead(ctx.meta, ctx.leaseId);
    } catch (e) {
      await this.abandonRead(ctx.leaseId);
      throw e;
    }
  }

  /** 列出所有在磁盘上仍有轮次目录的产物及其状态。 */
  async list(): Promise<ArtifactInfo[]> {
    this.assertOpen();
    return this.lock.withLock(() => {
      const out: ArtifactInfo[] = [];
      const artsDir = join(this.options.root, 'artifacts');
      if (!existsSync(artsDir)) return out;
      for (const id of readdirSync(artsDir)) {
        const current = this.state.currentRounds[id];
        if (current === undefined) continue;
        const meta = this.tryLoadRoundMeta(id, current);
        if (!meta) continue;
        out.push({
          artifactId: id,
          round: meta.round,
          complete: meta.completedAt !== null,
          expectedLength: meta.expectedLength,
          confirmedBytes: meta.confirmedBytes,
          lastByteAt: meta.lastByteAt,
          lastReadAt: meta.lastReadAt || null,
          completedAt: meta.completedAt,
        });
      }
      return out;
    });
  }

  /** 手动触发一次容量回收（测试/运维用），返回回收情况。 */
  async pruneNow(needBytes = 0): Promise<ReapResult> {
    this.assertOpen();
    return this.lock.withLock(() => {
      this.reconcile();
      return this.reclaim(needBytes);
    });
  }

  /** 当前实际计费字节数（完成正文 + 暂存已确认 + 未确认临时副本）。 */
  async usage(): Promise<UsageBreakdown> {
    this.assertOpen();
    return this.lock.withLock(() => this.computeUsage());
  }

  // ============================================================== 构建快照

  /**
   * 按构建名把一组【指定的已完成产物轮次】一次性发布为该构建的新版本。
   *
   * 原子性与保留策略：
   *  - 整组在全局锁下逐项验证：轮次存在、已完成、正文文件齐全且整体
   *    sha256/长度通过；任一成员失败都在任何落盘切换之前抛出，
   *    `current.json` 指针原样保留，旧版读者不受影响；
   *  - 新版本清单先以“临时文件 + fsync + rename”原子写入 versions/，
   *    再原子替换 current.json 指针（唯一切换点）。发布进程在切换途中
   *    被 SIGKILL，读者也只能读到完整的旧指针或完整的新指针；
   *  - 快照只引用既有轮次的 body.bin，不复制正文，不新增计费，
   *    与普通产物共享同一容量硬上限与回收机制。
   *
   * @returns 新发布版本的不可变清单（含版本号与成员校验信息）。
   */
  async publishBuildSnapshot(
    buildName: string,
    members: readonly SnapshotMemberRef[],
    options: PublishSnapshotOptions = {},
  ): Promise<BuildSnapshotManifest> {
    this.assertOpen();
    validateBuildName(buildName);
    const refs = normalizeSnapshotMembers(members);
    return this.lock.withLock(async () => {
      this.reconcile();

      // 1) 整组验证：全部通过才允许分配版本号与落盘。
      const verified: SnapshotMember[] = [];
      for (const ref of refs) {
        const meta = this.tryLoadRoundMeta(ref.artifactId, ref.round);
        if (!meta) {
          throw new ArtifactNotFoundError(
            `${ref.artifactId}#${roundDirName(ref.round)}`,
          );
        }
        if (meta.completedAt === null || !meta.bodyFile) {
          throw new ArtifactIncompleteError(
            ref.artifactId,
            meta.expectedLength - meta.confirmedBytes,
          );
        }
        const bodyPath = join(
          roundDir(this.options.root, ref.artifactId, ref.round),
          meta.bodyFile,
        );
        if (!existsSync(bodyPath)) {
          throw new ArtifactCorruptError(
            ref.artifactId,
            meta.expectedDigest,
            '<正文文件缺失>',
          );
        }
        // 发布前对每个成员正文做一次完整校验，杜绝把损坏轮次发成新版。
        const body = readFileSync(bodyPath);
        this.verifyDigest(
          meta.artifactId,
          meta.expectedLength,
          meta.expectedDigest,
          body,
        );
        verified.push({
          artifactId: meta.artifactId,
          round: meta.round,
          expectedLength: meta.expectedLength,
          expectedDigest: meta.expectedDigest,
        });
      }

      // 2) 分配单调版本号：扫描已落盘清单取最大版本 +1。
      //    崩溃可能留下“已写清单但未切指针”的孤儿版本，它同样占用版本号，
      //    因此版本号永不复用、不会覆盖任何清单。
      const versionsDir = buildVersionsDir(this.options.root, buildName);
      mkdirSync(versionsDir, { recursive: true });
      let version = 1;
      for (const fileName of readdirSync(versionsDir)) {
        const v = snapshotVersionFromFileName(fileName);
        if (v !== null && v >= version) version = v + 1;
      }

      const manifest: BuildSnapshotManifest = {
        format: SNAPSHOT_FORMAT,
        schemaVersion: SNAPSHOT_SCHEMA_VERSION,
        buildName,
        version,
        publishedAt: Date.now(),
        members: verified,
      };

      // 3) 先原子落盘不可变版本清单（fsync 后 rename）。
      writeJsonAtomic(snapshotManifestPath(this.options.root, buildName, version), manifest);

      // 测试钩子：清单已可见、指针尚未切换的确定性窗口（仍持锁）。
      await options.beforeSwitch?.();

      // 4) 唯一切换点：原子替换当前指针。读者单次读到的必然是完整指针。
      const pointer: BuildPointer = { buildName, version };
      writeJsonAtomic(buildCurrentPath(this.options.root, buildName), pointer);

      return manifest;
    });
  }

  /** `publishBuildSnapshot` 的简短别名。 */
  async publishSnapshot(
    buildName: string,
    members: readonly SnapshotMemberRef[],
    options?: PublishSnapshotOptions,
  ): Promise<BuildSnapshotManifest> {
    return this.publishBuildSnapshot(buildName, members, options);
  }

  /**
   * 打开构建的某一版快照（默认打开 current.json 指向的最新已发布版）。
   *
   * 打开是整组语义：逐个核对清单成员固定轮次的 meta、完成状态与正文文件，
   * 任一成员已被容量回收/缺失则抛 {@link SnapshotUnavailableError}（整版未命中，
   * 绝不返回残缺句柄）。核对通过后登记一个覆盖该版【全部成员】的读租约，
   * 回收期间这些轮次全部受保护；返回的 {@link BuildSnapshotView} 固定该版，
   * 后续重建或发布都不影响其读取。
   */
  async openBuildSnapshot(
    buildName: string,
    version?: number,
  ): Promise<BuildSnapshotView> {
    this.assertOpen();
    validateBuildName(buildName);
    if (version !== undefined) {
      if (!Number.isInteger(version) || version <= 0) {
        throw new InvalidSnapshotError('version 必须是正整数');
      }
    }
    return this.lock.withLock(() => {
      this.reconcile();
      const manifest = this.loadSnapshotManifest(buildName, version);

      // 整版可用性核对：只看固定轮次是否还在磁盘上（正文摘要在每次读取时校验）。
      const missing: string[] = [];
      for (const m of manifest.members) {
        const meta = this.tryLoadRoundMeta(m.artifactId, m.round);
        let bodyPresent = false;
        if (meta && meta.completedAt !== null && meta.bodyFile) {
          const bodyPath = join(
            roundDir(this.options.root, m.artifactId, m.round),
            meta.bodyFile,
          );
          bodyPresent = existsSync(bodyPath);
        }
        if (!meta || meta.completedAt === null || !meta.bodyFile || !bodyPresent) {
          missing.push(`${m.artifactId}#${roundDirName(m.round)}`);
        }
      }
      if (missing.length > 0) {
        throw new SnapshotUnavailableError(buildName, manifest.version, missing);
      }

      // 登记整版读保护租约：一个文件覆盖全部成员，pid+starttime 供强杀后判死。
      const leaseId = `snap-lease-${Date.now().toString(36)}-${randomSuffix()}.json`;
      const record: SnapshotLeaseRecord = {
        id: leaseId,
        kind: 'build-snapshot',
        pid: process.pid,
        starttime: readProcessStarttime(process.pid),
        buildName,
        version: manifest.version,
        artifactIds: manifest.members.map((m) => m.artifactId),
        startedAt: Date.now(),
      };
      writeJsonAtomic(join(readsDir(this.root()), leaseId), record);

      return new BuildSnapshotView(manifest, leaseId, this);
    });
  }

  /** `openBuildSnapshot` 的简短别名。 */
  async openSnapshot(buildName: string, version?: number): Promise<BuildSnapshotView> {
    return this.openBuildSnapshot(buildName, version);
  }

  /**
   * 一次性读取某构建当前（或指定）版本中的单个成员正文：
   * 内部打开快照、完整校验读取后立即关闭并释放整版租约。
   * 需要多次/分次读取时请使用 {@link openBuildSnapshot} 返回的句柄。
   */
  async readSnapshotMember(
    buildName: string,
    artifactId: string,
    version?: number,
  ): Promise<Buffer> {
    const view = await this.openBuildSnapshot(buildName, version);
    try {
      return await view.read(artifactId);
    } finally {
      await view.close();
    }
  }

  // ============================================================== 内部：快照读取后端

  /** @internal 供 BuildSnapshotView 调用：按清单固定轮次完整读取并校验。 */
  async readPinnedMember(member: SnapshotMember): Promise<Buffer> {
    this.assertOpen();
    const { bodyPath } = this.resolvePinnedBody(member);
    const data = readFileSync(bodyPath);
    this.verifyDigest(member.artifactId, member.expectedLength, member.expectedDigest, data);
    await this.notePinnedRead(member);
    return data;
  }

  /** @internal 供 BuildSnapshotView.readRange 调用：整文校验通过后返回切片。 */
  async readPinnedMemberRange(
    member: SnapshotMember,
    offset: number,
    length: number,
  ): Promise<Buffer> {
    this.assertOpen();
    const { bodyPath } = this.resolvePinnedBody(member);
    const data = readFileSync(bodyPath);
    // 关键语义：即使只要一个区间，也完整读取并校验整个正文。
    this.verifyDigest(member.artifactId, member.expectedLength, member.expectedDigest, data);
    await this.notePinnedRead(member);
    return data.subarray(offset, offset + length);
  }

  /** @internal 供 BuildSnapshotView.readToFile 调用：流式完整校验落盘。 */
  async readPinnedMemberToFile(member: SnapshotMember, destPath: string): Promise<void> {
    this.assertOpen();
    const { bodyPath } = this.resolvePinnedBody(member);
    const hash = createHash('sha256');
    let bytes = 0;
    const source = createReadStream(bodyPath);
    const sink = createWriteStream(destPath);
    source.on('data', (chunk: string | Buffer) => {
      const buf = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      hash.update(buf);
      bytes += buf.length;
    });
    await new Promise<void>((resolve, reject) => {
      source.on('error', reject);
      sink.on('error', reject);
      sink.on('finish', resolve);
      source.pipe(sink);
    });
    const actual = hash.digest('hex');
    if (bytes !== member.expectedLength || actual !== member.expectedDigest) {
      throw new ArtifactCorruptError(member.artifactId, member.expectedDigest, actual);
    }
    await this.notePinnedRead(member);
  }

  /** @internal 供 BuildSnapshotView.close 调用：删除整版租约（尽力而为）。 */
  async releaseSnapshotLease(leaseId: string): Promise<void> {
    await this.lock
      .withLock(() => rmSync(join(readsDir(this.root()), leaseId), { force: true }))
      .catch(() => {
        /* 租约残留留给下次 reconcile 的陈旧回收 */
      });
  }

  /** 定位快照成员固定轮次的正文；轮次/正文缺失按未命中/损坏处理。 */
  private resolvePinnedBody(member: SnapshotMember): { bodyPath: string } {
    const meta = this.tryLoadRoundMeta(member.artifactId, member.round);
    if (!meta) {
      // 视图打开时已核对存在且租约保护整版；走到这里只可能是外部删除。
      throw new ArtifactNotFoundError(
        `${member.artifactId}#${roundDirName(member.round)}`,
      );
    }
    if (meta.completedAt === null || !meta.bodyFile) {
      throw new ArtifactIncompleteError(member.artifactId, meta.expectedLength - meta.confirmedBytes);
    }
    const bodyPath = join(
      roundDir(this.options.root, member.artifactId, member.round),
      meta.bodyFile,
    );
    if (!existsSync(bodyPath)) {
      throw new ArtifactCorruptError(member.artifactId, member.expectedDigest, '<正文文件缺失>');
    }
    return { bodyPath };
  }

  /** 成功读取后刷新该固定轮次的 lastReadAt（参与 LRU 排序），失败不影响已交付数据。 */
  private async notePinnedRead(member: SnapshotMember): Promise<void> {
    try {
      await this.lock.withLock(() => {
        const meta = this.tryLoadRoundMeta(member.artifactId, member.round);
        if (!meta) return;
        meta.lastReadAt = Date.now();
        writeJsonAtomic(roundMetaPath(this.root(), meta.artifactId, meta.round), meta);
      });
    } catch {
      /* 计量时间戳更新失败无害；读校验已经通过并交付 */
    }
  }

  /** 读取构建指针（或指定版本）并载入清单。 */
  private loadSnapshotManifest(buildName: string, version?: number): BuildSnapshotManifest {
    let resolvedVersion = version;
    if (resolvedVersion === undefined) {
      const pointerPath = buildCurrentPath(this.root(), buildName);
      if (!existsSync(pointerPath)) throw new SnapshotNotFoundError(buildName);
      let pointer: BuildPointer;
      try {
        pointer = JSON.parse(readFileSync(pointerPath, 'utf8')) as BuildPointer;
      } catch (e) {
        throw new BuildSnapshotError(`构建指针文件损坏：${pointerPath}（${(e as Error).message}）`);
      }
      if (pointer.buildName !== buildName || !Number.isInteger(pointer.version) || pointer.version <= 0) {
        throw new BuildSnapshotError(`构建指针内容非法：${pointerPath}`);
      }
      resolvedVersion = pointer.version;
    }
    const manifestPath = snapshotManifestPath(this.root(), buildName, resolvedVersion);
    if (!existsSync(manifestPath)) {
      throw new SnapshotNotFoundError(buildName);
    }
    try {
      const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as BuildSnapshotManifest;
      if (manifest.buildName !== buildName || manifest.version !== resolvedVersion) {
        throw new BuildSnapshotError(`快照清单与请求版本不一致：${manifestPath}`);
      }
      return manifest;
    } catch (e) {
      if (e instanceof BuildSnapshotError) throw e;
      throw new BuildSnapshotError(`快照清单文件损坏：${manifestPath}（${(e as Error).message}）`);
    }
  }

  // ============================================================== 内部：读取

  private async beginRead(artifactId: string): Promise<{
    meta: RoundMeta;
    leaseId: string;
    bodyPath: string;
  }> {
    return this.lock.withLock(() => {
      this.reconcile();
      const meta = this.loadCurrentMeta(artifactId);
      if (meta.completedAt === null || !meta.bodyFile) {
        throw new ArtifactIncompleteError(
          artifactId,
          meta.expectedLength - meta.confirmedBytes,
        );
      }
      const bodyPath = join(
        roundDir(this.options.root, artifactId, meta.round),
        meta.bodyFile,
      );
      if (!existsSync(bodyPath)) {
        throw new ArtifactCorruptError(artifactId, meta.expectedDigest, '<正文文件缺失>');
      }
      // 建立读租约：读期间该产物受保护，不能被容量回收。
      const leaseId = `lease-${Date.now().toString(36)}-${randomSuffix()}.json`;
      writeJsonAtomic(join(readsDir(this.root()), leaseId), {
        id: leaseId,
        pid: process.pid,
        starttime: readProcessStarttime(process.pid),
        artifactId,
        startedAt: Date.now(),
      });
      return { meta, leaseId, bodyPath };
    });
  }

  private async finishRead(meta: RoundMeta, leaseId: string): Promise<void> {
    await this.lock.withLock(() => {
      meta.lastReadAt = Date.now();
      writeJsonAtomic(roundMetaPath(this.root(), meta.artifactId, meta.round), meta);
      rmSync(join(readsDir(this.root()), leaseId), { force: true });
    });
  }

  private async abandonRead(leaseId: string): Promise<void> {
    await this.lock
      .withLock(() => rmSync(join(readsDir(this.root()), leaseId), { force: true }))
      .catch(() => {
        /* 错误即将抛给调用方，租约残留留给下次 reconcile 的陈旧回收 */
      });
  }

  private verifyBody(meta: RoundMeta, data: Buffer): void {
    this.verifyDigest(meta.artifactId, meta.expectedLength, meta.expectedDigest, data);
  }

  /** 按声明长度与整体 sha256 完整校验一段正文；不符抛 ArtifactCorruptError。 */
  private verifyDigest(
    artifactId: string,
    expectedLength: number,
    expectedDigest: string,
    data: Buffer,
  ): void {
    if (data.length !== expectedLength) {
      throw new ArtifactCorruptError(
        artifactId,
        expectedDigest,
        `<长度不符：${data.length} != ${expectedLength}>`,
      );
    }
    const actual = sha256(data);
    if (actual !== expectedDigest) {
      throw new ArtifactCorruptError(artifactId, expectedDigest, actual);
    }
  }

  // ============================================================== 内部：完成

  /**
   * 收齐后合并各段临时副本为正文：拼接并同步计算整体摘要，
   * 校验通过后原子改名 body.bin 再翻转 completedAt。
   *
   * 任何一步崩溃，已确认段都保持不动：接手进程重试最后一段时走幂等
   * 去重路径，会重新触发本流程，整个过程可安全重放。
   */
  private finalizeRound(meta: RoundMeta): void {
    this.finalizeRoundSync(meta);
  }

  // ============================================================== 内部：容量与回收

  /** 容量硬上限检查；不够就回收，还不够就明确拒绝。 */
  private ensureCapacity(needBytes: number): void {
    if (this.computeUsage().total + needBytes <= this.options.capacityBytes) return;
    this.reclaim(needBytes);
    const after = this.computeUsage();
    if (after.total + needBytes > this.options.capacityBytes) {
      throw new CapacityExceededError(
        needBytes,
        this.options.capacityBytes,
        Math.max(0, this.options.capacityBytes - after.total),
      );
    }
  }

  /**
   * 回收顺序：
   *   1. 超过 stagingTtlMs 没收到新字节的暂存轮次（最久没动的先回收）；
   *   2. 完成产物按上次成功读取时间从旧到新（LRU）回收。
   * 保留期内的暂存、存在活跃读租约的产物一律跳过。
   */
  private reclaim(needBytes: number): ReapResult {
    this.cleanStaleReadLeases();
    const reapedRounds: string[] = [];
    let reclaimedBytes = 0;
    const fits = (): boolean =>
      this.computeUsage().total + needBytes <= this.options.capacityBytes;

    const all = this.allRoundMetas();

    // 阶段 1：回收超过 TTL 没收到新字节的暂存。
    // needBytes=0 表示维护性回收（pruneNow），扫掉全部过期暂存；
    // needBytes>0 是写入触发的腾挪，满足需求即停。
    const maintainOnly = needBytes === 0;
    const staleStaging = all
      .filter((m) => m.completedAt === null)
      .sort((a, b) => a.lastByteAt - b.lastByteAt);
    for (const meta of staleStaging) {
      if (!maintainOnly && fits()) break;
      if (Date.now() - meta.lastByteAt < this.options.stagingTtlMs) continue;
      if (this.hasActiveReadLease(meta.artifactId)) continue;
      reclaimedBytes += this.roundOnDiskSize(meta);
      this.deleteRound(meta);
      reapedRounds.push(`${meta.artifactId}#r${meta.round}(staging)`);
    }

    // 阶段 2：仍不满足需求时，完成产物按上次成功读取时间从旧到新回收。
    if (!fits()) {
      const completed = all
        .filter((m) => m.completedAt !== null)
        .sort((a, b) => a.lastReadAt - b.lastReadAt || (a.completedAt ?? 0) - (b.completedAt ?? 0));
      for (const meta of completed) {
        if (fits()) break;
        if (this.hasActiveReadLease(meta.artifactId)) continue;
        reclaimedBytes += this.roundOnDiskSize(meta);
        this.deleteRound(meta);
        reapedRounds.push(`${meta.artifactId}#r${meta.round}(completed)`);
      }
    }
    return { reclaimedBytes, reapedRounds };
  }

  private deleteRound(meta: RoundMeta): void {
    const dir = roundDir(this.root(), meta.artifactId, meta.round);
    rmSync(dir, { recursive: true, force: true });
    const artDir = join(this.root(), 'artifacts', meta.artifactId);
    if (existsSync(artDir) && readdirSync(artDir).length === 0) {
      rmSync(artDir, { recursive: true, force: true });
    }
    // 注意：currentRounds 里的轮次号保留不动，轮次号永不复用，
    // 旧一轮的迟到请求会因轮次号小于当前值而被拒绝。
  }

  /**
   * 计费口径：完成正文 + 暂存已确认段 + 未确认临时副本，逐份临时副本计费；
   * 稀疏空洞、已释放空间、元数据（meta/state/租约/锁）和内存缓冲不计入。
   */
  private computeUsage(): UsageBreakdown {
    let completed = 0;
    let staging = 0;
    let unconfirmedTmp = 0;
    for (const meta of this.allRoundMetas()) {
      const dir = roundDir(this.root(), meta.artifactId, meta.round);
      if (meta.completedAt !== null && meta.bodyFile) {
        const body = join(dir, meta.bodyFile);
        if (existsSync(body)) completed += this.fileSize(body);
        continue;
      }
      const referenced = new Set(meta.segments.map((s) => s.file));
      for (const seg of meta.segments) {
        const p = join(dir, 'tmp', seg.file);
        if (existsSync(p)) staging += seg.length;
      }
      const tmpDir = join(dir, 'tmp');
      if (existsSync(tmpDir)) {
        for (const f of readdirSync(tmpDir)) {
          if (!referenced.has(f)) unconfirmedTmp += this.fileSize(join(tmpDir, f));
        }
      }
      for (const f of existsSync(dir) ? readdirSync(dir) : []) {
        if (f.startsWith('body.tmp-')) unconfirmedTmp += this.fileSize(join(dir, f));
      }
    }
    return {
      completed,
      staging,
      unconfirmedTmp,
      total: completed + staging + unconfirmedTmp,
    };
  }

  private roundOnDiskSize(meta: RoundMeta): number {
    const dir = roundDir(this.root(), meta.artifactId, meta.round);
    let size = 0;
    const walk = (d: string): void => {
      if (!existsSync(d)) return;
      for (const name of readdirSync(d)) {
        const p = join(d, name);
        const st = statSync(p);
        if (st.isDirectory()) walk(p);
        else if (!name.endsWith('.json') && !name.endsWith('.lock')) size += st.size;
      }
    };
    walk(dir);
    return size;
  }

  private fileSize(p: string): number {
    return statSync(p).size;
  }

  // ============================================================== 内部：崩溃恢复

  /**
   * 每次加锁操作前执行：
   *  - 清理死进程留下的读租约（读进程被 kill -9 后自动解除保护）；
   *  - 清理未确认的孤儿临时副本和中断的 body 合并临时文件；
   *  - 修复引用了缺失段文件的元数据（摘掉丢失段，等待补交）；
   *  - 对“已收齐但崩溃在完成流程中”的轮次幂等重放 finalize。
   */
  private reconcile(): void {
    this.cleanStaleReadLeases();
    this.reconcileBuilds();
    const artsRoot = join(this.root(), 'artifacts');
    if (!existsSync(artsRoot)) return;
    for (const artifactId of readdirSync(artsRoot)) {
      const artDir = join(artsRoot, artifactId);
      for (const roundName of readdirSync(artDir)) {
        const dir = join(artDir, roundName);
        const metaPath = join(dir, 'meta.json');
        let meta: RoundMeta;
        try {
          meta = JSON.parse(readFileSync(metaPath, 'utf8')) as RoundMeta;
        } catch {
          // 元数据不可读：整个轮次目录无法解释，按垃圾回收。
          rmSync(dir, { recursive: true, force: true });
          continue;
        }
        const tmpDir = join(dir, 'tmp');
        const referenced = new Set(meta.segments.map((s) => s.file));

        // 摘掉引用文件已丢失的段（正常 fsync 流程下不会发生，仅作防御）。
        const alive = meta.segments.filter((s) => existsSync(join(tmpDir, s.file)));
        if (alive.length !== meta.segments.length) {
          meta.segments = alive;
          meta.confirmedBytes = alive.reduce((n, s) => n + s.length, 0);
        }

        if (meta.completedAt !== null) {
          // 完成轮次：清掉中断的合并临时文件。正文缺失属不可自动修复的
          // 损坏，保留现场让 read 抛出 ArtifactCorruptError。
          for (const f of existsSync(dir) ? readdirSync(dir) : []) {
            if (f.startsWith('body.tmp-')) rmSync(join(dir, f), { force: true });
          }
          // 正常情况下完成时段副本已删除；残留即上次完成中断的垃圾。
          for (const seg of meta.segments) {
            rmSync(join(tmpDir, seg.file), { force: true });
          }
          continue;
        }

        // 暂存轮次：清孤儿临时副本（含未确认写入与中断的合并）。
        if (existsSync(tmpDir)) {
          for (const f of readdirSync(tmpDir)) {
            if (!referenced.has(f)) rmSync(join(tmpDir, f), { force: true });
          }
        }
        for (const f of existsSync(dir) ? readdirSync(dir) : []) {
          if (f.startsWith('body.tmp-') || f === BODY_FILE) {
            // 崩溃在 rename 之后、meta 翻转之前：删掉半成品，稍后重新合并。
            rmSync(join(dir, f), { force: true });
          }
        }
        writeJsonAtomic(metaPath, meta);

      if (meta.confirmedBytes === meta.expectedLength) {
        // 收齐但没完成：幂等重放合并（崩溃在完成流程中途的接手路径）。
        this.finalizeRoundSync(meta);
      }
      }
      if (readdirSync(artDir).length === 0) rmSync(artDir, { recursive: true, force: true });
    }
  }

  /** reconcile 使用的同步可重放完成流程。 */
  private finalizeRoundSync(meta: RoundMeta): void {
    const dir = roundDir(this.root(), meta.artifactId, meta.round);
    const tmpDir = join(dir, 'tmp');
    const hash = createHash('sha256');
    const chunks: Buffer[] = [];
    let total = 0;
    for (const seg of meta.segments) {
      const buf = readFileSync(join(tmpDir, seg.file));
      if (buf.length !== seg.length || sha256(buf) !== seg.digest) {
        throw new ArtifactCorruptError(meta.artifactId, seg.digest, sha256(buf));
      }
      hash.update(buf);
      chunks.push(buf);
      total += buf.length;
    }
    const actual = hash.digest('hex');
    if (total !== meta.expectedLength || actual !== meta.expectedDigest) {
      // 整体摘要不通过：保持暂存，等待 TTL 回收或客户端开新一轮。
      return;
    }
    const bodyTmp = join(dir, `body.tmp-${randomSuffix()}`);
    writeBufferAtomic(bodyTmp, Buffer.concat(chunks));
    renameSync(bodyTmp, join(dir, BODY_FILE));
    for (const seg of meta.segments) rmSync(join(tmpDir, seg.file), { force: true });
    meta.bodyFile = BODY_FILE;
    meta.completedAt = Date.now();
    meta.lastReadAt = meta.completedAt;
    writeJsonAtomic(roundMetaPath(this.root(), meta.artifactId, meta.round), meta);
  }

  /**
   * 清理构建快照目录中上次进程崩溃留下的原子写临时文件
   * （`current.json.tmp-*`、`v*.json.tmp-*`）。正式清单/指针都经
   * “临时文件 + rename”落盘，崩溃只会留下无人引用的临时副本。
   */
  private reconcileBuilds(): void {
    const buildsRoot = join(this.root(), 'builds');
    if (!existsSync(buildsRoot)) return;
    const walk = (d: string): void => {
      for (const name of readdirSync(d)) {
        const p = join(d, name);
        const st = statSync(p);
        if (st.isDirectory()) {
          walk(p);
        } else if (name.includes('.tmp-')) {
          rmSync(p, { force: true });
        }
      }
    };
    try {
      walk(buildsRoot);
    } catch {
      /* 个别文件竞争删除无妨，下次 reconcile 再清 */
    }
  }

  private cleanStaleReadLeases(): void {
    const dir = readsDir(this.root());
    if (!existsSync(dir)) return;
    for (const f of readdirSync(dir)) {
      const p = join(dir, f);
      let rec: { pid?: number; starttime?: number };
      try {
        rec = JSON.parse(readFileSync(p, 'utf8')) as { pid?: number; starttime?: number };
      } catch {
        rmSync(p, { force: true });
        continue;
      }
      if (typeof rec.pid !== 'number' || rec.pid === process.pid) continue;
      // pid + /proc starttime 双重确认，pid 复用也不会误杀。
      if (!isProcessAlive(rec.pid, rec.starttime ?? -1)) {
        rmSync(p, { force: true });
      }
    }
  }

  private hasActiveReadLease(artifactId: string): boolean {
    const dir = readsDir(this.root());
    if (!existsSync(dir)) return false;
    return readdirSync(dir).some((f) => {
      try {
        const rec = JSON.parse(readFileSync(join(dir, f), 'utf8')) as {
          artifactId?: string;
          /** 构建快照租约：一个租约覆盖整版全部成员。 */
          artifactIds?: string[];
        };
        if (rec.artifactId === artifactId) return true;
        return Array.isArray(rec.artifactIds) && rec.artifactIds.includes(artifactId);
      } catch {
        return false;
      }
    });
  }

  // ============================================================== 内部：元数据

  private loadState(): CacheState {
    const p = statePath(this.root());
    if (!existsSync(p)) {
      return { version: LAYOUT_VERSION, currentRounds: {} };
    }
    try {
      const s = JSON.parse(readFileSync(p, 'utf8')) as CacheState;
      if (s.version !== LAYOUT_VERSION) {
        throw new Error(`不支持的缓存布局版本：${s.version}（期望 ${LAYOUT_VERSION}）`);
      }
      return s;
    } catch (e) {
      throw new Error(`缓存状态文件损坏：${p}（${(e as Error).message}）`);
    }
  }

  private saveState(): void {
    writeJsonAtomic(statePath(this.root()), this.state);
  }

  private tryLoadRoundMeta(artifactId: string, round: number): RoundMeta | null {
    const p = roundMetaPath(this.root(), artifactId, round);
    if (!existsSync(p)) return null;
    return JSON.parse(readFileSync(p, 'utf8')) as RoundMeta;
  }

  private loadCurrentMeta(artifactId: string): RoundMeta {
    const round = this.state.currentRounds[artifactId];
    if (round === undefined) throw new ArtifactNotFoundError(artifactId);
    const meta = this.tryLoadRoundMeta(artifactId, round);
    if (!meta) throw new ArtifactNotFoundError(artifactId);
    return meta;
  }

  /** 写入专用：拒绝旧轮次的迟到请求，保证轮次隔离。 */
  private loadRoundMetaForWrite(artifactId: string, round: number): RoundMeta {
    const current = this.state.currentRounds[artifactId];
    if (current === undefined) throw new ArtifactNotFoundError(artifactId, true);
    if (round !== current) {
      throw new InvalidWriteError(
        `轮次 ${round} 已过期：产物 ${artifactId} 当前轮次为 ${current}，旧轮次的迟到请求一律拒绝`,
      );
    }
    const meta = this.tryLoadRoundMeta(artifactId, round);
    if (!meta) throw new ArtifactNotFoundError(artifactId, true);
    return meta;
  }

  private allRoundMetas(): RoundMeta[] {
    const out: RoundMeta[] = [];
    const artsRoot = join(this.root(), 'artifacts');
    if (!existsSync(artsRoot)) return out;
    for (const id of readdirSync(artsRoot)) {
      const artDir = join(artsRoot, id);
      for (const roundName of readdirSync(artDir)) {
        const p = join(artDir, roundName, 'meta.json');
        if (!existsSync(p)) continue;
        try {
          out.push(JSON.parse(readFileSync(p, 'utf8')) as RoundMeta);
        } catch {
          /* reconcile 会清理 */
        }
      }
    }
    return out;
  }

  // ============================================================== 内部：缺口与校验

  private findOverlap(
    segments: StoredSegment[],
    offset: number,
    length: number,
  ): StoredSegment | null {
    const end = offset + length;
    for (const s of segments) {
      const sEnd = s.offset + s.length;
      if (sEnd <= offset) continue;
      if (s.offset >= end) break; // segments 已按 offset 排序
      return s;
    }
    return null;
  }

  /** 仅根据元数据中的已确认段计算缺口，不触碰正文文件。 */
  private computeGaps(meta: RoundMeta): Gap[] {
    const gaps: Gap[] = [];
    let cursor = 0;
    for (const s of meta.segments) {
      if (s.offset > cursor) gaps.push({ offset: cursor, length: s.offset - cursor });
      cursor = Math.max(cursor, s.offset + s.length);
    }
    if (cursor < meta.expectedLength) {
      gaps.push({ offset: cursor, length: meta.expectedLength - cursor });
    }
    return gaps;
  }

  private toGapStatus(meta: RoundMeta): GapStatus {
    return {
      artifactId: meta.artifactId,
      round: meta.round,
      expectedLength: meta.expectedLength,
      confirmedBytes: meta.confirmedBytes,
      complete: meta.completedAt !== null,
      digestVerified: meta.completedAt !== null,
      gaps: this.computeGaps(meta),
    };
  }

  // ============================================================== 杂项

  private root(): string {
    return this.options.root;
  }

  private assertOpen(): void {
    if (this.closed) throw new Error('缓存实例已关闭');
  }

    private validateId(id: string): void {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(id)) {
      throw new InvalidWriteError(
        `非法产物标识：${id}（允许字母数字、点、下划线、连字符，最长 128）`,
      );
    }
  }
}
