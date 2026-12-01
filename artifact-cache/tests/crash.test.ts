import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { ArtifactCache, ArtifactCorruptError, sha256 } from '../src/index.js';
import { makeTempRoot, removeRoot, TestWorker, waitUntil } from './helpers.js';

let root: string;

before(() => {
  root = makeTempRoot('ac-crash-');
});
after(() => {
  TestWorker.killAll();
  removeRoot(root);
});

test('崩溃在最后一段写入后：新进程接手，重试最后一段幂等完成', async () => {
  const id = 'crash-last-seg';
  const full = Buffer.concat([
    Buffer.from('aaaa-'.repeat(20)),
    Buffer.from('bbbb-'.repeat(20)),
    Buffer.from('cccc-'.repeat(20)),
  ]);
  const cut = Math.floor(full.length / 3) * 2;

  const a = TestWorker.start();
  await a.call({ op: 'open', root, capacityBytes: 1 << 20, stagingTtlMs: 60_000 });
  await a.call({ op: 'begin', id, length: full.length, digest: sha256(full) });
  await a.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: full.subarray(0, cut).toString('base64'),
  });
  // 发送最后一段后立刻 SIGKILL（可能落在落盘前、落盘后或完成合并中途）。
  a.send({
    op: 'write',
    id,
    round: 1,
    offset: cut,
    b64: full.subarray(cut).toString('base64'),
  });
  a.kill();
  await waitUntil(() => a.isDead, 3_000, '进程 A 被强杀');

  const b = TestWorker.start();
  await b.call({ op: 'open', root, capacityBytes: 1 << 20, stagingTtlMs: 60_000 });

  // 无论 A 崩溃在哪个窗口，B 重试最后一段都应收敛到完成状态。
  const r = await b.call({
    op: 'write',
    id,
    round: 1,
    offset: cut,
    b64: full.subarray(cut).toString('base64'),
  });
  assert.equal(r.error, undefined);
  assert.equal((r.ok as { complete: boolean }).complete, true);

  const read = await b.call({ op: 'read', id });
  assert.ok(Buffer.from((read.ok as { b64: string }).b64, 'base64').equals(full));

  // 无孤儿临时文件残留。
  const roundDir = join(root, 'artifacts', id, 'r0000000001');
  const tmpFiles = readdirSync(join(roundDir, 'tmp')).filter((f) => f.startsWith('seg-'));
  assert.equal(tmpFiles.length, 0);
  const leftovers = readdirSync(roundDir).filter((f) => f.startsWith('body.tmp-'));
  assert.equal(leftovers.length, 0);
  await b.gracefulStop();
});

test('崩溃在未确认写入窗口：孤儿临时副本被清理且不计入已确认字节', async () => {
  const id = 'crash-orphan';
  const a = TestWorker.start();
  await a.call({ op: 'open', root, capacityBytes: 1 << 20, stagingTtlMs: 60_000 });
  await a.call({ op: 'begin', id, length: 50, digest: sha256(Buffer.alloc(50)) });
  await a.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: Buffer.alloc(20, 7).toString('base64'),
  });
  a.kill();
  await waitUntil(() => a.isDead, 3_000, '进程 A 退出');

  // 手工在 tmp 目录放一个“孤儿”临时文件，模拟写了副本但没来得及确认。
  const tmpDir = join(root, 'artifacts', id, 'r0000000001', 'tmp');
  writeFileSync(join(tmpDir, 'seg-99-orphan.tmp'), Buffer.alloc(30, 9));

  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const u = await cache.usage();
  assert.equal(u.unconfirmedTmp, 0); // 打开时已清理
  assert.ok(!existsSync(join(tmpDir, 'seg-99-orphan.tmp')));
  const status = await cache.queryGaps(id);
  assert.equal(status.confirmedBytes, 20);
  assert.deepEqual(status.gaps, [{ offset: 20, length: 30 }]);
  cache.close();
});

test('正文损坏在独立读进程中被完整校验拦截', async () => {
  const id = 'cross-corrupt';
  const body = Buffer.from('cross-process-corruption-check-0001');
  const owner = TestWorker.start();
  await owner.call({ op: 'open', root, capacityBytes: 1 << 20, stagingTtlMs: 60_000 });
  await owner.call({ op: 'begin', id, length: body.length, digest: sha256(body) });
  await owner.call({
    op: 'write',
    id,
    round: 1,
    offset: 0,
    b64: body.toString('base64'),
  });
  await owner.gracefulStop();

  // 外部损坏正文。
  const bodyPath = join(root, 'artifacts', id, 'r0000000001', 'body.bin');
  const broken = Buffer.from(body);
  const last = broken.length - 1;
  broken[last] = (broken[last] ?? 0) ^ 0xff;
  writeFileSync(bodyPath, broken);

  const reader = TestWorker.start();
  await reader.call({ op: 'open', root, capacityBytes: 1 << 20, stagingTtlMs: 60_000 });
  const r = await reader.call({ op: 'read', id });
  assert.equal(r.error?.name, ArtifactCorruptError.name);
  await reader.gracefulStop();
});

test('未确认临时副本逐份计费，确认/清理后计量回落', async () => {
  const meterRoot = makeTempRoot('ac-meter-');
  try {
    const cache = await ArtifactCache.open({
      root: meterRoot,
      capacityBytes: 10_000,
      stagingTtlMs: 60_000,
    });
    const id = 'meter';
    const full = Buffer.alloc(120, 0x70);
    await cache.beginWrite(id, full.length, sha256(full));
    await cache.writeSegment(id, 1, 0, full.subarray(0, 60));
    let u = await cache.usage();
    assert.equal(u.staging, 60);
    assert.equal(u.total, 60);

    // 手工放入未确认临时副本：应逐份计入 unconfirmedTmp。
    const tmpDir = join(meterRoot, 'artifacts', id, 'r0000000001', 'tmp');
    writeFileSync(join(tmpDir, 'seg-60-unconfirmed.tmp'), Buffer.alloc(40));
    u = await cache.usage();
    assert.equal(u.unconfirmedTmp, 40);
    assert.equal(u.total, 100);

    // 重新打开触发 reconcile，孤儿被清。
    cache.close();
    const reopened = await ArtifactCache.open({
      root: meterRoot,
      capacityBytes: 10_000,
      stagingTtlMs: 60_000,
    });
    u = await reopened.usage();
    assert.equal(u.unconfirmedTmp, 0);
    assert.equal(u.total, 60);
    reopened.close();
  } finally {
    removeRoot(meterRoot);
  }
});
