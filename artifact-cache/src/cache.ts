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
  CacheState,
  LAYOUT_VERSION,
  lockPath,
  readsDir,
  roundDir,
  roundMetaPath,
  roundTmpDir,
  RoundMeta,
  StoredSegment,
  statePath,
} from './model.js';
import { writeJsonAtomic, writeBufferAtomic } from './persistence.js';
import {
  ArtifactCorruptError,
  ArtifactIncompleteError,
  ArtifactNotFoundError,
  CapacityExceededError,
  InvalidWriteError,
} from './errors.js';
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

const BODY_FILE = 'body.bin';

/**
 * 多进程共享的本地持久化产物缓存。
 *
 * 所有变更性操作都在同一把跨进程文件锁下串行执行；读取在锁外进行，
 * 靠读租约文件防止正在读取的完成产物被回收。
 */
export class ArtifactCache {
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
    if (data.length !== meta.expectedLength) {
      throw new ArtifactCorruptError(
        meta.artifactId,
        meta.expectedDigest,
        `<长度不符：${data.length} != ${meta.expectedLength}>`,
      );
    }
    const actual = sha256(data);
    if (actual !== meta.expectedDigest) {
      throw new ArtifactCorruptError(meta.artifactId, meta.expectedDigest, actual);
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
        };
        return rec.artifactId === artifactId;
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
