import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import {
  ArtifactCache,
  ArtifactCorruptError,
  ArtifactIncompleteError,
  ArtifactNotFoundError,
  InvalidSnapshotError,
  SnapshotNotFoundError,
  SnapshotUnavailableError,
  sha256,
} from '../src/index.js';
import {
  buildCurrentPath,
  snapshotManifestPath,
} from '../src/model.js';
import { makeTempRoot, removeRoot } from './helpers.js';

const roots: string[] = [];
function newRoot(prefix: string): string {
  const r = makeTempRoot(prefix);
  roots.push(r);
  return r;
}

after(() => {
  for (const r of roots) removeRoot(r);
});

/** 用单段写入把一个产物轮次完整提交，返回轮次号。 */
async function completeRound(
  cache: ArtifactCache,
  id: string,
  body: Buffer,
): Promise<number> {
  const started = await cache.beginWrite(id, body.length, sha256(body));
  const w = await cache.writeSegment(started.artifactId, started.round, 0, body);
  assert.equal(w.complete, true);
  return started.round;
}

test('构建快照入口：整组指定轮次一次发布为新版，清单与原子指针落盘', async () => {
  const root = newRoot('ac-snap-publish-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });

  const web = Buffer.from('snapshot-publish-web-body-' + 'w'.repeat(80));
  const data = Buffer.from('snapshot-publish-data-body-' + 'd'.repeat(80));
  const rWeb = await completeRound(cache, 'pub-web', web);
  const rData = await completeRound(cache, 'pub-data', data);
  assert.equal(rWeb, 1);
  assert.equal(rData, 1);

  const manifest = await cache.publishBuildSnapshot('release', [
    { artifactId: 'pub-web', round: rWeb },
    { artifactId: 'pub-data', round: rData },
  ]);
  assert.equal(manifest.format, 'artifact-build-snapshot');
  assert.equal(manifest.schemaVersion, 1);
  assert.equal(manifest.buildName, 'release');
  assert.equal(manifest.version, 1);
  assert.equal(manifest.members.length, 2);
  assert.deepEqual(
    manifest.members.map((m) => m.artifactId),
    ['pub-web', 'pub-data'],
  );
  const webMember = manifest.members.find((m) => m.artifactId === 'pub-web')!;
  assert.equal(webMember.round, 1);
  assert.equal(webMember.expectedLength, web.length);
  assert.equal(webMember.expectedDigest, sha256(web));

  // 磁盘布局：不可变版本清单 + 原子当前指针。
  assert.ok(existsSync(snapshotManifestPath(root, 'release', 1)));
  assert.ok(existsSync(buildCurrentPath(root, 'release')));
  const pointer = JSON.parse(readFileSync(buildCurrentPath(root, 'release'), 'utf8'));
  assert.deepEqual(pointer, { buildName: 'release', version: 1 });

  // 打开当前版得到固定成员的句柄。
  const view = await cache.openBuildSnapshot('release');
  assert.equal(view.version, 1);
  assert.equal(view.members.length, 2);
  assert.ok((await view.read('pub-web')).equals(web));
  assert.ok((await view.read('pub-data')).equals(data));
  await view.close();

  // 从未发布的构建 => SnapshotNotFoundError。
  await assert.rejects(() => cache.openBuildSnapshot('never-built'), SnapshotNotFoundError);

  cache.close();
});

test('版本替换：新发布切换当前指针；已打开的旧句柄固定旧轮次，可分次/分块读取', async () => {
  const root = newRoot('ac-snap-replace-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const build = 'replace';

  // ---- 第 1 代成员并发布 v1 ----
  const webV1 = Buffer.from('web-body-version-one-' + '1'.repeat(64));
  const apiV1 = Buffer.from('api-body-version-one-' + '2'.repeat(64));
  await completeRound(cache, 'rep-web', webV1);
  await completeRound(cache, 'rep-api', apiV1);
  const v1 = await cache.publishBuildSnapshot(build, [
    { artifactId: 'rep-web', round: 1 },
    { artifactId: 'rep-api', round: 1 },
  ]);
  assert.equal(v1.version, 1);

  // 旧版句柄先打开并持有。
  const oldView = await cache.openBuildSnapshot(build);
  assert.equal(oldView.version, 1);

  // ---- 重建：同标识开新一轮（round=2），正文换代 ----
  const webV2 = Buffer.from('web-body-version-two-' + '3'.repeat(64));
  const apiV2 = Buffer.from('api-body-version-two-' + '4'.repeat(64));
  const rw2 = await cache.beginWrite('rep-web', webV2.length, sha256(webV2));
  assert.equal(rw2.round, 2);
  await cache.writeSegment('rep-web', 2, 0, webV2);
  const ra2 = await cache.beginWrite('rep-api', apiV2.length, sha256(apiV2));
  assert.equal(ra2.round, 2);
  await cache.writeSegment('rep-api', 2, 0, apiV2);

  // ---- 发布 v2 整组并切换指针 ----
  const v2 = await cache.publishSnapshot(build, [
    { artifactId: 'rep-web', round: 2 },
    { artifactId: 'rep-api', round: 2 },
  ]); // 别名入口
  assert.equal(v2.version, 2);
  const pointer = JSON.parse(readFileSync(buildCurrentPath(root, build), 'utf8'));
  assert.equal(pointer.version, 2);

  // 新读者打开 => 新版正文。
  const newView = await cache.openSnapshot(build); // 别名入口
  assert.equal(newView.version, 2);
  assert.ok((await newView.read('rep-web')).equals(webV2));
  assert.ok((await newView.read('rep-api')).equals(apiV2));

  // 旧句柄不受重建/发布影响：分次读取该版选定正文。
  assert.ok((await oldView.read('rep-web')).equals(webV1));
  assert.ok((await oldView.read('rep-api')).equals(apiV1));
  assert.ok((await oldView.read('rep-web')).equals(webV1)); // 重复读仍一致

  // 分块多次读取：每次都完整校验，切片拼接等于完整旧正文。
  const chunk = 13;
  const parts: Buffer[] = [];
  for (let off = 0; off < webV1.length; off += chunk) {
    const len = Math.min(chunk, webV1.length - off);
    const part = await oldView.readRange('rep-web', off, len);
    assert.ok(part.equals(webV1.subarray(off, off + len)));
    parts.push(Buffer.from(part));
  }
  assert.ok(Buffer.concat(parts).equals(webV1));

  // 区间参数非法被拒（不触碰正文）。
  await assert.rejects(() => oldView.readRange('rep-web', -1, 10), InvalidSnapshotError);
  await assert.rejects(() => oldView.readRange('rep-web', 0, 0), InvalidSnapshotError);
  await assert.rejects(
    () => oldView.readRange('rep-web', webV1.length - 5, 10),
    InvalidSnapshotError,
  );
  // 读取不属于本版的成员 => 明确报错。
  await assert.rejects(() => oldView.read('rep-web-other'), InvalidSnapshotError);

  // 历史版本清单仍可按版本号打开，内容固定为 v1。
  const history = await cache.openBuildSnapshot(build, 1);
  assert.equal(history.version, 1);
  assert.ok((await history.read('rep-api')).equals(apiV1));
  await history.close();

  await newView.close();
  await oldView.close();
  // 关闭后句柄不可再读。
  await assert.rejects(() => oldView.read('rep-web'), /已关闭/);

  cache.close();
});

test('整组验证失败保留原版：损坏/缺失/未完成/非法参数都不切换指针', async () => {
  const root = newRoot('ac-snap-validate-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const build = 'val';

  const a1 = Buffer.from('validate-a-gen1-' + 'a'.repeat(60));
  const b1 = Buffer.from('validate-b-gen1-' + 'b'.repeat(60));
  await completeRound(cache, 'val-a', a1);
  await completeRound(cache, 'val-b', b1);
  await cache.publishBuildSnapshot(build, [
    { artifactId: 'val-a', round: 1 },
    { artifactId: 'val-b', round: 1 },
  ]);

  // val-a 重建到第 2 轮并发布 v2（val-b 仍引用 r1）。
  const a2 = Buffer.from('validate-a-gen2-' + 'A'.repeat(60));
  await completeRound(cache, 'val-a', a2);
  await cache.publishBuildSnapshot(build, [
    { artifactId: 'val-a', round: 2 },
    { artifactId: 'val-b', round: 1 },
  ]);

  // 外部损坏 val-b 的正文：整组校验必须失败。
  const bBodyPath = join(root, 'artifacts', 'val-b', 'r0000000001', 'body.bin');
  const broken = Buffer.from(b1);
  broken[0] = (broken[0] ?? 0) ^ 0xff;
  writeFileSync(bBodyPath, broken);

  await assert.rejects(
    () =>
      cache.publishBuildSnapshot(build, [
        { artifactId: 'val-a', round: 2 },
        { artifactId: 'val-b', round: 1 },
      ]),
    ArtifactCorruptError,
  );

  // 没有产生 v3 清单，指针仍是 v2。
  const versionsDir = join(root, 'builds', build, 'versions');
  assert.deepEqual(
    readdirSync(versionsDir).sort(),
    ['v0000000001.json', 'v0000000002.json'],
  );
  assert.equal(
    JSON.parse(readFileSync(buildCurrentPath(root, build), 'utf8')).version,
    2,
  );

  // 当前 v2 仍可打开：完好的 val-a 正常；损坏的 val-b 在读取时被完整校验拦截。
  const current = await cache.openBuildSnapshot(build);
  assert.equal(current.version, 2);
  assert.ok((await current.read('val-a')).equals(a2));
  await assert.rejects(() => current.read('val-b'), ArtifactCorruptError);
  await assert.rejects(
    () => current.readRange('val-b', 0, 10),
    ArtifactCorruptError,
  );
  await current.close();

  // ---- 另一个构建：缺失轮次 / 未完成轮次 / 非法参数 ----
  const build2 = 'val-err';
  const okBody = Buffer.from('still-good-member-' + 'g'.repeat(40));
  await completeRound(cache, 'err-ok', okBody);
  await cache.publishBuildSnapshot(build2, [{ artifactId: 'err-ok', round: 1 }]);

  // 指定了不存在的轮次 => ArtifactNotFoundError，原版本保留。
  await assert.rejects(
    () =>
      cache.publishBuildSnapshot(build2, [
        { artifactId: 'err-ok', round: 1 },
        { artifactId: 'err-ghost', round: 7 },
      ]),
    ArtifactNotFoundError,
  );
  // 未收齐的暂存轮次 => ArtifactIncompleteError。
  await cache.beginWrite('err-staging', 50, sha256(Buffer.alloc(50)));
  await cache.writeSegment('err-staging', 1, 0, Buffer.alloc(20, 7));
  await assert.rejects(
    () =>
      cache.publishBuildSnapshot(build2, [
        { artifactId: 'err-ok', round: 1 },
        { artifactId: 'err-staging', round: 1 },
      ]),
    ArtifactIncompleteError,
  );
  // 非法组形状 / 构建名 / 版本号。
  await assert.rejects(
    () => cache.publishBuildSnapshot(build2, []),
    InvalidSnapshotError,
  );
  await assert.rejects(
    () =>
      cache.publishBuildSnapshot(build2, [
        { artifactId: 'err-ok', round: 1 },
        { artifactId: 'err-ok', round: 1 },
      ]),
    InvalidSnapshotError,
  );
  await assert.rejects(
    () => cache.publishBuildSnapshot('bad build!', [{ artifactId: 'err-ok', round: 1 }]),
    InvalidSnapshotError,
  );
  await assert.rejects(
    () => cache.publishBuildSnapshot(build2, [{ artifactId: 'err-ok', round: 0 }]),
    InvalidSnapshotError,
  );
  await assert.rejects(
    () => cache.openBuildSnapshot(build2, 0),
    InvalidSnapshotError,
  );

  // build2 的指针始终是 v1，内容完好。
  const still = await cache.openBuildSnapshot(build2);
  assert.equal(still.version, 1);
  assert.ok((await still.read('err-ok')).equals(okBody));
  await still.close();

  cache.close();
});

test('快照正文损坏：打开仍成功，但整份/分块/流式读取都完整校验失败', async () => {
  const root = newRoot('ac-snap-corrupt-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const body = Buffer.from('snapshot-corruption-check-body-' + 'z'.repeat(220));
  await completeRound(cache, 'corr-member', body);
  await cache.publishBuildSnapshot('corr-build', [{ artifactId: 'corr-member', round: 1 }]);

  const view = await cache.openBuildSnapshot('corr-build');
  assert.ok((await view.read('corr-member')).equals(body));

  // 破坏落盘正文一个字节。
  const bodyPath = join(root, 'artifacts', 'corr-member', 'r0000000001', 'body.bin');
  const broken = Buffer.from(body);
  broken[120] = (broken[120] ?? 0) ^ 0x01;
  writeFileSync(bodyPath, broken);

  await assert.rejects(() => view.read('corr-member'), ArtifactCorruptError);
  await assert.rejects(() => view.readRange('corr-member', 50, 30), ArtifactCorruptError);
  const dest = join(root, 'corr-stream-out.bin');
  await assert.rejects(() => view.readToFile('corr-member', dest), ArtifactCorruptError);

  await view.close();
  cache.close();
});

test('快照复用同一轮次正文、零额外计费，与缓存共享硬额度计量', async () => {
  const root = newRoot('ac-snap-usage-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 100_000,
    stagingTtlMs: 60_000,
  });
  const bodyA = Buffer.alloc(1000, 0x61);
  const bodyB = Buffer.alloc(2000, 0x62);
  await completeRound(cache, 'use-a', bodyA);
  await completeRound(cache, 'use-b', bodyB);

  const before = await cache.usage();
  assert.equal(before.completed, 3000);
  assert.equal(before.total, 3000);

  await cache.publishBuildSnapshot('usage-build', [
    { artifactId: 'use-a', round: 1 },
    { artifactId: 'use-b', round: 1 },
  ]);
  const afterPublish = await cache.usage();
  assert.deepEqual(afterPublish, before); // 清单 JSON 不计费、不复制正文

  const view = await cache.openBuildSnapshot('usage-build');
  const afterOpen = await cache.usage();
  assert.deepEqual(afterOpen, before); // 租约 JSON 不计费
  assert.ok((await view.read('use-a')).equals(bodyA));
  assert.ok((await view.read('use-b')).equals(bodyB));
  await view.close();

  // 每个轮次目录里仍只有一份 body.bin，没有快照副本。
  const roundDirA = join(root, 'artifacts', 'use-a', 'r0000000001');
  assert.equal(readdirSync(roundDirA).filter((f) => f === 'body.bin').length, 1);
  assert.ok(existsSync(snapshotManifestPath(root, 'usage-build', 1)));

  cache.close();
});

test('打开快照只保护该版全部成员；close 释放租约后成员可被回收', async () => {
  const root = newRoot('ac-snap-lease-inproc-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 10_000,
    stagingTtlMs: 60_000,
  });
  const bodyA = Buffer.from('inproc-lease-member-a-' + 'a'.repeat(120));
  const bodyB = Buffer.from('inproc-lease-member-b-' + 'b'.repeat(120));
  const rA = await completeRound(cache, 'il-a', bodyA);
  const rB = await completeRound(cache, 'il-b', bodyB);
  await cache.publishBuildSnapshot('lease-inproc', [
    { artifactId: 'il-a', round: rA },
    { artifactId: 'il-b', round: rB },
  ]);

  const view = await cache.openBuildSnapshot('lease-inproc');
  const readsDirPath = join(root, 'reads');
  const leaseFiles = readdirSync(readsDirPath).filter((f) => f.startsWith('snap-lease-'));
  assert.equal(leaseFiles.length, 1);
  const rec = JSON.parse(readFileSync(join(readsDirPath, leaseFiles[0]!), 'utf8')) as {
    kind: string;
    artifactIds: string[];
  };
  assert.equal(rec.kind, 'build-snapshot');
  assert.deepEqual([...rec.artifactIds].sort(), ['il-a', 'il-b']);

  // 同进程的另一个缓存实例触发回收：租约属于本进程仍有效，两成员都跳过。
  const guard = await ArtifactCache.open({
    root,
    capacityBytes: 10_000,
    stagingTtlMs: 60_000,
  });
  let reap = await guard.pruneNow(10_000);
  assert.ok(!reap.reapedRounds.some((n) => n.includes('il-a')));
  assert.ok(!reap.reapedRounds.some((n) => n.includes('il-b')));
  assert.ok(
    existsSync(join(root, 'artifacts', 'il-a', `r${String(rA).padStart(10, '0')}`, 'body.bin')),
  );
  assert.ok(
    existsSync(join(root, 'artifacts', 'il-b', `r${String(rB).padStart(10, '0')}`, 'body.bin')),
  );

  // 主动关闭句柄 => 租约文件删除，保护解除。
  await view.close();
  assert.equal(
    readdirSync(readsDirPath).filter((f) => f.startsWith('snap-lease-')).length,
    0,
  );

  reap = await guard.pruneNow(10_000);
  assert.ok(reap.reapedRounds.some((n) => n.includes('il-a')));
  assert.ok(reap.reapedRounds.some((n) => n.includes('il-b')));
  assert.ok(!existsSync(join(root, 'artifacts', 'il-a')));
  assert.ok(!existsSync(join(root, 'artifacts', 'il-b')));

  guard.close();
  cache.close();
});

test('未打开的快照：任一成员被容量回收后，打开时整版未命中', async () => {
  const root = newRoot('ac-snap-miss-');
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: 4096,
    stagingTtlMs: 60_000,
  });
  const bodyA = Buffer.from('miss-snapshot-member-a-' + 'm'.repeat(60));
  const bodyB = Buffer.from('miss-snapshot-member-b-' + 'n'.repeat(60));
  await completeRound(cache, 'miss-a', bodyA);
  await completeRound(cache, 'miss-b', bodyB);
  await cache.publishBuildSnapshot('miss-build', [
    { artifactId: 'miss-a', round: 1 },
    { artifactId: 'miss-b', round: 1 },
  ]);
  // 从未打开过快照 => 没有任何读租约保护。
  cache.close();

  // 新实例触发维护性/强需求回收：两个完成成员按 LRU 被回收。
  const reopened = await ArtifactCache.open({
    root,
    capacityBytes: 4096,
    stagingTtlMs: 60_000,
  });
  const reap = await reopened.pruneNow(100_000);
  assert.equal(reap.reapedRounds.length, 2);
  assert.ok(!existsSync(join(root, 'artifacts', 'miss-a')));
  assert.ok(!existsSync(join(root, 'artifacts', 'miss-b')));

  // 发布元数据（指针 + 清单）仍在。
  assert.ok(existsSync(buildCurrentPath(root, 'miss-build')));
  assert.ok(existsSync(snapshotManifestPath(root, 'miss-build', 1)));

  // 之后打开 => 整版未命中，错误列出全部缺失成员。
  await assert.rejects(
    () => reopened.openBuildSnapshot('miss-build'),
    (e: unknown) => {
      assert.ok(e instanceof SnapshotUnavailableError);
      assert.equal(e.buildName, 'miss-build');
      assert.equal(e.version, 1);
      assert.equal(e.missingMembers.length, 2);
      assert.ok(e.missingMembers.some((m) => m.includes('miss-a')));
      assert.ok(e.missingMembers.some((m) => m.includes('miss-b')));
      return true;
    },
  );
  // 一次性读取入口同样整版失败，不会交付残缺成员。
  await assert.rejects(
    () => reopened.readSnapshotMember('miss-build', 'miss-a'),
    SnapshotUnavailableError,
  );

  reopened.close();
});
