import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { ArtifactCache, CapacityExceededError, sha256 } from '../src/index.js';
import { makeTempRoot, removeRoot, TestWorker, waitUntil } from './helpers.js';

const roots: string[] = [];
function newRoot(prefix: string): string {
  const r = makeTempRoot(prefix);
  roots.push(r);
  return r;
}
after(() => {
  TestWorker.killAll();
  for (const r of roots) removeRoot(r);
});

async function makeCompleted(
  cache: ArtifactCache,
  id: string,
  size: number,
  fill = 0x61,
): Promise<Buffer> {
  const body = Buffer.alloc(size, fill);
  await cache.beginWrite(id, size, sha256(body));
  const w = await cache.writeSegment(id, 1, 0, body);
  assert.equal(w.complete, true);
  return body;
}

test('回收第一优先级：超过 TTL 没收到新字节的暂存，保留期内不动', async () => {
  const root = newRoot('ac-ttl-');
  const ttl = 400;
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 10_000,
    stagingTtlMs: ttl,
  });

  const freshHead = Buffer.from('fresh-staging-body'); // 18 字节
  const freshTail = Buffer.from('tail'); // 5 字节，等待后补到偏移 18
  await cache.beginWrite(
    'stg-fresh',
    freshHead.length + freshTail.length,
    sha256(Buffer.alloc(freshHead.length + freshTail.length)),
  );
  await cache.writeSegment('stg-fresh', 1, 0, freshHead);

  const old = Buffer.from('old-staging-body');
  await cache.beginWrite('stg-old', old.length, sha256(Buffer.alloc(old.length)));
  await cache.writeSegment('stg-old', 1, 0, old);

  // 等 stg-old 的 lastByteAt 超过 TTL；等待结束后给 stg-fresh 本体补一段，
  // 把它的 lastByteAt 刷新到保留期内。
  await new Promise((r) => setTimeout(r, ttl + 60));
  await cache.writeSegment('stg-fresh', 1, freshHead.length, freshTail);

  // 维护性回收（need=0）：扫掉所有过 TTL 的暂存，保留期内的不动。
  const reap = await cache.pruneNow(0);
  assert.ok(reap.reapedRounds.some((n) => n.includes('stg-old')));
  assert.ok(!reap.reapedRounds.some((n) => n.includes('stg-fresh')));
  assert.ok(!existsSync(join(root, 'artifacts', 'stg-old')));
  assert.ok(existsSync(join(root, 'artifacts', 'stg-fresh')));
  cache.close();
});

test('回收第二优先级：完成产物按上次成功读取时间从旧到新（LRU）', async () => {
  const root = newRoot('ac-lru-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 10_000,
    stagingTtlMs: 60_000,
  });
  await makeCompleted(cache, 'lru-a', 100, 0x61);
  await new Promise((r) => setTimeout(r, 15));
  await makeCompleted(cache, 'lru-b', 100, 0x62);
  await new Promise((r) => setTimeout(r, 15));
  await makeCompleted(cache, 'lru-c', 100, 0x63);

  // a 再读一次 => b 变成最久没读的。
  await cache.read('lru-a');

  // 需求大到当前空闲放不下（300 已用，需要再容纳 9800），
  // 触发完成产物 LRU 回收：最旧的 b 先被回收。
  const reap = await cache.pruneNow(9_800);
  assert.ok(reap.reapedRounds.some((n) => n.includes('lru-b')));
  assert.ok(!reap.reapedRounds.some((n) => n.includes('lru-a')));
  assert.ok(!existsSync(join(root, 'artifacts', 'lru-b')));
  assert.ok(existsSync(join(root, 'artifacts', 'lru-a')));
  assert.ok(existsSync(join(root, 'artifacts', 'lru-c')));
  cache.close();
});

test('正在读取的产物不能回收；读进程被强杀后保护自动解除', async () => {
  const root = newRoot('ac-lease-');
  const worker = TestWorker.start();
  await worker.call({
    op: 'open',
    root,
    capacityBytes: 10_000,
    stagingTtlMs: 60_000,
  });
  const body = Buffer.from('protected-by-read-lease-' + 'q'.repeat(180));
  await worker.call({ op: 'begin', id: 'read-protect', length: body.length, digest: sha256(body) });
  await worker.call({
    op: 'write',
    id: 'read-protect',
    round: 1,
    offset: 0,
    b64: body.toString('base64'),
  });

  // worker 建立读租约并回复 holding（随后阻塞在 holdMs 睡眠里）。
  const holding = worker.call({ op: 'readSlow', id: 'read-protect', holdMs: 30_000 });
  const reply = await holding;
  assert.ok((reply.ok as { holding?: boolean } | undefined)?.holding);
  assert.ok(readdirSync(join(root, 'reads')).length > 0);

  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 10_000,
    stagingTtlMs: 60_000,
  });
  // 需求大于剩余空间，强制触发回收；读租约活跃的产物必须被跳过。
  let reap = await cache.pruneNow(10_000);
  assert.ok(!reap.reapedRounds.some((n) => n.includes('read-protect')));
  assert.ok(existsSync(join(root, 'artifacts', 'read-protect')));

  // 读进程异常退出。
  worker.kill();
  await waitUntil(() => worker.isDead, 3_000, '读进程退出');

  // 新操作触发陈旧租约清理后，产物可以被回收。
  reap = await cache.pruneNow(10_000);
  assert.ok(reap.reapedRounds.some((n) => n.includes('read-protect')));
  assert.ok(!existsSync(join(root, 'artifacts', 'read-protect')));
  assert.equal(readdirSync(join(root, 'reads')).length, 0);
  cache.close();
});

test('分段刚好占满额度时，收齐的产物仍能提交', async () => {
  const tightRoot = newRoot('ac-exact-');
  const size = 256;
  const cache = await ArtifactCache.open({
    root: tightRoot,
    capacityBytes: size,
    stagingTtlMs: 60_000,
  });
  const body = Buffer.from(Array.from({ length: size }, (_, i) => i % 251));
  await cache.beginWrite('exact', size, sha256(body));
  // 分三段，最后一段写入后用量恰好等于额度。
  await cache.writeSegment('exact', 1, 0, body.subarray(0, 100));
  await cache.writeSegment('exact', 1, 100, body.subarray(100, 200));
  const w = await cache.writeSegment('exact', 1, 200, body.subarray(200));
  assert.equal(w.complete, true);
  assert.equal((await cache.usage()).total, size);
  assert.ok((await cache.read('exact')).equals(body));
  cache.close();
});

test('写入触发的自动回收：先 TTL 暂存、再 LRU 完成产物，仍不足则拒绝', async () => {
  const tightRoot = newRoot('ac-auto-');
  const cache = await ArtifactCache.open({
    root: tightRoot,
    capacityBytes: 400,
    stagingTtlMs: 50,
  });
  // 两个完成产物各 150 字节（共 300）。
  await makeCompleted(cache, 'done-a', 150, 0x61);
  await new Promise((r) => setTimeout(r, 10));
  await makeCompleted(cache, 'done-b', 150, 0x62);
  // 一个暂存 80 字节，等它过 TTL。
  await cache.beginWrite('stg', 80, sha256(Buffer.alloc(80)));
  await cache.writeSegment('stg', 1, 0, Buffer.alloc(80, 0x63));
  await new Promise((r) => setTimeout(r, 80));

  // 新写 200 字节：回收过期暂存(80)+最旧完成产物(150) 后，
  // 只剩 done-b(150)，200 写入 => 350 <= 400。
  const body = Buffer.alloc(200, 0x64);
  await cache.beginWrite('new-art', 200, sha256(body));
  const w = await cache.writeSegment('new-art', 1, 0, body);
  assert.equal(w.complete, true);
  assert.ok(!existsSync(join(tightRoot, 'artifacts', 'stg')));
  assert.ok(!existsSync(join(tightRoot, 'artifacts', 'done-a')));
  assert.ok(existsSync(join(tightRoot, 'artifacts', 'done-b')));

  // 再要 100 => 回收 done-b(150) 后 200 占用，写 100 => 300 可以。
  const body2 = Buffer.alloc(100, 0x65);
  await cache.beginWrite('new-art-2', 100, sha256(body2));
  const w2 = await cache.writeSegment('new-art-2', 1, 0, body2);
  assert.equal(w2.complete, true);

  // 当前 300；再来 300 字节：即使把现有 300 全部回收，也只剩 400 额度里的
  // 400 空闲——但回收后 new-art/new-art-2 已不存在，写入需要 300 是够的。
  // 因此构造一个超过整库容量的写入，任何回收都救不了，必须拒绝。
  await cache.beginWrite('too-big', 401, sha256(Buffer.alloc(401)));
  await assert.rejects(
    () => cache.writeSegment('too-big', 1, 0, Buffer.alloc(401)),
    CapacityExceededError,
  );
  cache.close();
});
