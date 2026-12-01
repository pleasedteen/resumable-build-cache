import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync, existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';import {
  ArtifactCache,
  ArtifactCorruptError,
  ArtifactIncompleteError,
  InvalidWriteError,
  sha256,
} from '../src/index.js';
import { makeTempRoot, removeRoot } from './helpers.js';

let root: string;
let cache: ArtifactCache;

const body = Buffer.from('the quick brown fox jumps over the lazy dog 0123456789');
const digest = sha256(body);

before(async () => {
  root = makeTempRoot();
  cache = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
});

after(async () => {
  cache.close();
  removeRoot(root);
});

test('乱序分段写入：缺口查询只依赖元数据，收齐并校验后才可命中', async () => {
  const r = await cache.beginWrite('art-basic', body.length, digest);
  assert.equal(r.round, 1);

  // 初始缺口就是整个正文。
  let status = await cache.queryGaps('art-basic');
  assert.deepEqual(status.gaps, [{ offset: 0, length: body.length }]);
  assert.equal(status.complete, false);

  // 先写中间段。
  const mid = body.subarray(10, 25);
  let w = await cache.writeSegment('art-basic', 1, 10, mid);
  assert.equal(w.alreadyConfirmed, false);
  assert.equal(w.confirmedBytes, 15);
  assert.equal(w.complete, false);
  status = await cache.queryGaps('art-basic');
  assert.deepEqual(status.gaps, [
    { offset: 0, length: 10 },
    { offset: 25, length: body.length - 25 },
  ]);

  // 再写尾部、头部，凑齐。
  await cache.writeSegment('art-basic', 1, 25, body.subarray(25));
  await cache.writeSegment('art-basic', 1, 0, body.subarray(0, 10));

  status = await cache.queryGaps('art-basic');
  assert.equal(status.complete, true);
  assert.deepEqual(status.gaps, []);

  const got = await cache.read('art-basic');
  assert.ok(got.equals(body));
});

test('未收齐时读取报 Incomplete，且不会命中', async () => {
  await cache.beginWrite('art-incomplete', 8, sha256(Buffer.from('12345678')));
  await cache.writeSegment('art-incomplete', 1, 0, Buffer.from('1234'));
  await assert.rejects(() => cache.read('art-incomplete'), ArtifactIncompleteError);
});

test('同一段重试只存一份（幂等去重），不同内容改写已确认字节被拒', async () => {
  const id = 'art-dedup';
  await cache.beginWrite(id, 12, sha256(Buffer.from('abcdefghijkl')));
  const seg = Buffer.from('abcdef');
  const first = await cache.writeSegment(id, 1, 0, seg);
  assert.equal(first.alreadyConfirmed, false);

  // 完全相同的 offset/length/digest：幂等，不计费、不落第二份。
  const again = await cache.writeSegment(id, 1, 0, Buffer.from(seg));
  assert.equal(again.alreadyConfirmed, true);
  assert.equal(again.confirmedBytes, 6);
  const tmpDir = join(root, 'artifacts', id, 'r0000000001', 'tmp');
  assert.equal(readdirSync(tmpDir).filter((f) => f.startsWith('seg-')).length, 1);

  // 同区间不同内容 => 已确认字节不可改写。
  await assert.rejects(
    () => cache.writeSegment(id, 1, 0, Buffer.from('XYZDEF')),
    InvalidWriteError,
  );
  // 部分重叠 => 同样拒绝。
  await assert.rejects(
    () => cache.writeSegment(id, 1, 3, Buffer.from('DEFGH')),
    InvalidWriteError,
  );
});

test('段级摘要不符时拒绝确认且不留临时副本', async () => {
  const id = 'art-badseg';
  await cache.beginWrite(id, 6, sha256(Buffer.from('abcdef')));
  const seg = Buffer.from('abcdef');
  await assert.rejects(
    () => cache.writeSegment(id, 1, 0, seg, sha256(Buffer.from('nope'))),
    ArtifactCorruptError,
  );
  const tmpDir = join(root, 'artifacts', id, 'r0000000001', 'tmp');
  assert.equal(readdirSync(tmpDir).length, 0);
  const status = await cache.queryGaps(id);
  assert.equal(status.confirmedBytes, 0);
});

test('每次读取都完整校验：正文损坏后读取失败', async () => {
  const id = 'art-corrupt';
  const good = Buffer.from('persisted-artifact-body');
  await cache.beginWrite(id, good.length, sha256(good));
  await cache.writeSegment(id, 1, 0, good);
  assert.ok((await cache.read(id)).equals(good));

  // 直接破坏落盘正文（模拟磁盘/外部损坏）。
  const bodyPath = join(root, 'artifacts', id, 'r0000000001', 'body.bin');
  const broken = Buffer.from(good);
  broken[0] = broken[0] === 0x78 ? 0x79 : 0x78;
  writeFileSync(bodyPath, broken);

  await assert.rejects(() => cache.read(id), ArtifactCorruptError);
  // 损坏的正文仍在磁盘上（不静默吞掉），由容量回收或运维处理。
  assert.ok(existsSync(bodyPath));
});

test('整体摘要错误的产物即使收齐也不能命中', async () => {
  const id = 'art-wrongdigest';
  const payload = Buffer.from('hello-world-1234');
  await cache.beginWrite(id, payload.length, sha256(Buffer.from('different-content-xxxxx')));
  const w = await cache.writeSegment(id, 1, 0, payload);
  // 收齐但整体摘要不通过：不翻转完成状态。
  assert.equal(w.complete, false);
  assert.equal(w.confirmedBytes, payload.length);
  await assert.rejects(() => cache.read(id), ArtifactIncompleteError);
  const status = await cache.queryGaps(id);
  assert.equal(status.complete, false);
  assert.deepEqual(status.gaps, []);
});

test('越界段与非法参数被拒绝', async () => {
  const id = 'art-bounds';
  await cache.beginWrite(id, 10, sha256(Buffer.alloc(10)));
  await assert.rejects(
    () => cache.writeSegment(id, 1, 8, Buffer.alloc(4)),
    InvalidWriteError,
  );
  await assert.rejects(
    () => cache.writeSegment(id, 1, 0, Buffer.alloc(0)),
    InvalidWriteError,
  );
});

test('重启后缺口查询不扫全库、不重读正文：直接由新实例读 meta 得到', async () => {
  const id = 'art-restart-gap';
  const full = Buffer.from('0123456789abcdef');
  await cache.beginWrite(id, full.length, sha256(full));
  await cache.writeSegment(id, 1, 0, full.subarray(0, 4));
  await cache.writeSegment(id, 1, 8, full.subarray(8));

  // 全新实例 = 进程重启视角。
  const reopened = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const status = await reopened.queryGaps(id);
  assert.equal(status.confirmedBytes, 12);
  assert.deepEqual(status.gaps, [{ offset: 4, length: 4 }]);
  assert.equal(status.complete, false);
  reopened.close();
});

test('list 与 usage 的计量口径', async () => {
  const list = await cache.list();
  const ids = list.map((i) => i.artifactId);
  assert.ok(ids.includes('art-basic'));
  const u = await cache.usage();
  assert.equal(u.total, u.completed + u.staging + u.unconfirmedTmp);
  // 元数据文件不计费：完成产物只按正文长度计。
  const basic = list.find((i) => i.artifactId === 'art-basic')!;
  assert.ok(basic.complete);
  assert.ok(u.completed >= body.length);
  assert.equal(u.unconfirmedTmp, 0);
});

test('readToFile 流式交付并整体校验；损坏时失败且不留半成品语义', async () => {
  const id = 'art-stream';
  const full = Buffer.from('stream-to-file-' + '0'.repeat(500));
  await cache.beginWrite(id, full.length, sha256(full));
  await cache.writeSegment(id, 1, 0, full.subarray(0, 300));
  await cache.writeSegment(id, 1, 300, full.subarray(300));

  const dest = join(root, 'streamed.bin');
  await cache.readToFile(id, dest);
  assert.ok(readFileSync(dest).equals(full));

  // 损坏后流式读取同样失败。
  const bodyPath = join(root, 'artifacts', id, 'r0000000001', 'body.bin');
  const broken = Buffer.from(full);
  broken[10] = (broken[10] ?? 0) ^ 0x01;
  writeFileSync(bodyPath, broken);
  const dest2 = join(root, 'streamed-bad.bin');
  await assert.rejects(() => cache.readToFile(id, dest2), ArtifactCorruptError);
});
