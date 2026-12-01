import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import {
  ArtifactCache,
  CapacityExceededError,
  sha256,
} from '../src/index.js';
import { makeTempRoot, removeRoot, TestWorker, waitUntil } from './helpers.js';

const CAP = 1 << 20;
const TTL = 60_000;

let root: string;

before(() => {
  root = makeTempRoot();
});
after(() => {
  TestWorker.killAll();
  removeRoot(root);
});

async function openWorker(): Promise<TestWorker> {
  const w = TestWorker.start();
  const r = await w.call({ op: 'open', root, capacityBytes: CAP, stagingTtlMs: TTL });
  assert.equal(r.error, undefined);
  return w;
}

test('真实多进程：原进程被 SIGKILL 后，接手进程复用已确认字节并完成', async () => {
  const id = 'mp-takeover';
  const full = Buffer.from('a'.repeat(100) + 'b'.repeat(100) + 'c'.repeat(100));
  const digest = sha256(full);

  // 进程 A 开启写入，确认前两段后被强制结束。
  const a = await openWorker();
  let r = await a.call({ op: 'begin', id, length: full.length, digest });
  assert.equal(r.error, undefined);
  r = await a.call({ op: 'write', id, round: 1, offset: 0, b64: full.subarray(0, 100).toString('base64') });
  assert.equal(r.error, undefined);
  r = await a.call({ op: 'write', id, round: 1, offset: 100, b64: full.subarray(100, 200).toString('base64') });
  assert.equal(r.error, undefined);
  a.kill();
  await waitUntil(() => a.isDead, 3_000, '进程 A 退出');

  // 进程 B 接手：缺口查询不依赖 A 的任何内存状态。
  const b = await openWorker();
  r = await b.call({ op: 'gaps', id });
  assert.equal(r.error, undefined);
  assert.deepEqual((r.ok as { gaps: unknown }).gaps, [{ offset: 200, length: 100 }]);

  // B 重试 A 已确认的段 => 幂等去重，只存一份。
  r = await b.call({ op: 'write', id, round: 1, offset: 0, b64: full.subarray(0, 100).toString('base64') });
  assert.equal((r.ok as { alreadyConfirmed: boolean }).alreadyConfirmed, true);

  // B 补交缺口，产物完成并通过整体校验。
  r = await b.call({ op: 'write', id, round: 1, offset: 200, b64: full.subarray(200).toString('base64') });
  assert.equal((r.ok as { complete: boolean }).complete, true);

  r = await b.call({ op: 'read', id });
  assert.equal(r.error, undefined);
  const got = Buffer.from((r.ok as { b64: string }).b64, 'base64');
  assert.ok(got.equals(full));

  // 磁盘上每段只有一份副本，且完成后段临时副本已清理。
  const tmpDir = join(root, 'artifacts', id, 'r0000000001', 'tmp');
  assert.equal(readdirSync(tmpDir).filter((f) => f.startsWith('seg-')).length, 0);
  assert.ok(existsSync(join(root, 'artifacts', id, 'r0000000001', 'body.bin')));
  await b.gracefulStop();
});

test('真实多进程：A 持锁崩溃后 B 能识别陈旧锁并接管', async () => {
  const id = 'mp-stale-lock';
  const full = Buffer.from('x'.repeat(64));
  const a = await openWorker();
  await a.call({ op: 'begin', id, length: full.length, digest: sha256(full) });
  // 让 A 持着全局锁，然后 SIGKILL。
  a.send({ op: 'holdLock', ms: 30_000 });
  await new Promise((r) => setTimeout(r, 300));
  a.kill();
  await waitUntil(() => a.isDead, 3_000, '持锁进程 A 退出');
  assert.ok(existsSync(join(root, 'locks', 'global.lock')));

  const b = await openWorker();
  // 陈旧锁应被自动接管，操作在几百毫秒内成功而不是等满超时。
  const started = Date.now();
  const r = await b.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: full.toString('base64'),
  });
  assert.equal(r.error, undefined);
  assert.ok(Date.now() - started < 10_000);
  assert.equal((r.ok as { complete: boolean }).complete, true);
  await b.gracefulStop();
});

test('真实多进程：多个进程并行读同一产物，每次都完整校验', async () => {
  const id = 'mp-parallel-read';
  const full = Buffer.from('parallel-read-body-' + 'z'.repeat(200));
  const owner = await openWorker();
  await owner.call({ op: 'begin', id, length: full.length, digest: sha256(full) });
  await owner.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: full.toString('base64'),
  });

  const readers = await Promise.all(
    Array.from({ length: 4 }, async () => {
      const w = await openWorker();
      const r = await w.call({ op: 'read', id });
      return { w, r };
    }),
  );
  for (const { w, r } of readers) {
    assert.equal(r.error, undefined);
    assert.ok(Buffer.from((r.ok as { b64: string }).b64, 'base64').equals(full));
    await w.gracefulStop();
  }
  await owner.gracefulStop();
});

test('轮次隔离：暂存回收后同标识开新一轮，旧轮次的迟到请求被拒绝', async () => {
  const id = 'mp-rounds';
  const full1 = Buffer.from('first-version-body-0001');
  const full2 = Buffer.from('second-version-body--0002');
  const w = await openWorker();

  await w.call({ op: 'begin', id, length: full1.length, digest: sha256(full1) });
  await w.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: full1.subarray(0, 8).toString('base64'),
  });

  // 用极短 TTL 的独立缓存实例回收掉第 1 轮暂存。
  const shortTtl = await ArtifactCache.open({
    root,
    capacityBytes: CAP,
    stagingTtlMs: 1,
  });
  // 让第 1 轮 lastByteAt 变旧。
  await new Promise((r) => setTimeout(r, 10));
  const reap = await shortTtl.pruneNow();
  assert.ok(reap.reapedRounds.some((name) => name.includes(id)));
  shortTtl.close();

  // 同标识开启第 2 轮。
  const r2 = await w.call({ op: 'begin', id, length: full2.length, digest: sha256(full2) });
  assert.equal((r2.ok as { round: number }).round, 2);

  // 旧一轮的迟到写入：轮次号不匹配，明确拒绝，不能污染新一轮。
  const late = await w.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: full1.toString('base64'),
  });
  assert.equal(late.error?.name, 'InvalidWriteError');

  // 新一轮正常完成并可读，内容是新版本。
  await w.call({
    op: 'write',
    id,
    round: 2,
    offset: 0,
    b64: full2.toString('base64'),
  });
  const read = await w.call({ op: 'read', id });
  assert.ok(Buffer.from((read.ok as { b64: string }).b64, 'base64').equals(full2));
  await w.gracefulStop();
});

test('容量硬上限：按实际保留字节计费，满额且无可回收对象时明确拒绝', async () => {
  const tightRoot = makeTempRoot('ac-tight-');
  try {
    const capacity = 300;
    const cache = await ArtifactCache.open({
      root: tightRoot,
      capacityBytes: capacity,
      stagingTtlMs: TTL,
    });
    // 占住 240 字节暂存（TTL 内不可回收）。
    const payload = Buffer.from('p'.repeat(120));
    await cache.beginWrite('cap-1', payload.length * 2, sha256(Buffer.alloc(payload.length * 2)));
    await cache.writeSegment('cap-1', 1, 0, payload);
    await cache.writeSegment('cap-1', 1, 120, payload);

    // 再申请 100 字节 => 340 > 300，腾不出空间，拒绝写入且不产生临时副本。
    await cache.beginWrite('cap-x', 100, sha256(Buffer.alloc(100)));
    await assert.rejects(
      () => cache.writeSegment('cap-x', 1, 0, Buffer.alloc(100)),
      CapacityExceededError,
    );
    const u = await cache.usage();
    assert.ok(u.total <= capacity);
    assert.equal(u.unconfirmedTmp, 0);
    cache.close();
  } finally {
    removeRoot(tightRoot);
  }
});
