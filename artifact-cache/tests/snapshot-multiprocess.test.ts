import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { ArtifactCache, SnapshotUnavailableError, sha256 } from '../src/index.js';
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

async function openWorker(root: string, capacityBytes = 1 << 20): Promise<TestWorker> {
  const w = TestWorker.start();
  const r = await w.call({
    op: 'open',
    root,
    capacityBytes,
    stagingTtlMs: 60_000,
  });
  assert.equal(r.error, undefined, r.error?.message);
  return w;
}

/** 父进程缓存夹具：把一个正文作为新轮次完整提交，返回轮次号。 */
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

/** 构造带代际标签的正文：`mp-snap|<tag>|<member>|<填充>`。 */
function genBody(tag: string, member: string, fill = 0x7a): Buffer {
  return Buffer.concat([
    Buffer.from(`mp-snap|${tag}|${member}|`, 'utf8'),
    Buffer.alloc(120, fill),
  ]);
}

interface ProbeSample {
  version: number;
  members: Array<{ id: string; b64: string }>;
}

/** 解码探针采样的正文，返回代际标签、成员标识与原始字节。 */
function decodeMember(b64: string): { tag: string; member: string; body: Buffer } {
  const body = Buffer.from(b64, 'base64');
  const parts = body.toString('utf8').split('|');
  return { tag: parts[1]!, member: parts[2]!, body };
}

/** 断言一次采样里整版成员同源（同一代）且字节与已知代际正文完全一致。 */
function assertSampleCoherent(
  sample: ProbeSample,
  gens: Map<string, Record<string, Buffer>>,
  memberIds: [string, string],
): void {
  assert.equal(sample.members.length, memberIds.length);
  const byId = new Map(sample.members.map((m) => [m.id, m]));
  const tags = new Set<string>();
  for (const id of memberIds) {
    const raw = byId.get(id);
    assert.ok(raw, `采样缺少成员 ${id}`);
    const d = decodeMember(raw!.b64);
    assert.equal(d.member, id, '正文标签中的成员标识应与清单一致');
    tags.add(d.tag);
    const expectedBody = gens.get(d.tag)?.[id];
    assert.ok(expectedBody, `采样到未知代际/成员 ${d.tag}/${id}（v${sample.version}）`);
    assert.ok(d.body.equals(expectedBody!), `成员 ${id} 正文与代际 ${d.tag} 期望不符`);
  }
  assert.equal(
    tags.size,
    1,
    `同一快照 v${sample.version} 的成员来自不同代际：${[...tags].join(',')}`,
  );
}

test('多进程版本替换：一个进程打开的旧版句柄在他进程发布新版后仍读旧版，新进程只读新版', async () => {
  const root = newRoot('ac-snap-mp-replace-');
  const setup = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const build = 'mp-replace';

  const a1 = genBody('gen1', 'mr-a', 0x61);
  const b1 = genBody('gen1', 'mr-b', 0x62);
  const rA1 = await completeRound(setup, 'mr-a', a1);
  const rB1 = await completeRound(setup, 'mr-b', b1);
  await setup.publishBuildSnapshot(build, [
    { artifactId: 'mr-a', round: rA1 },
    { artifactId: 'mr-b', round: rB1 },
  ]);

  // 旧读者进程：打开 v1，句柄跨命令持有（租约覆盖全版成员）。
  const oldReader = await openWorker(root);
  const pinReply = await oldReader.call({ op: 'snapPin', build });
  assert.equal(pinReply.error, undefined, pinReply.error?.message);
  assert.equal((pinReply.ok as { version: number }).version, 1);

  const readPinned = async (): Promise<{
    version: number;
    members: Array<{ id: string; b64: string }>;
  }> => {
    const r = await oldReader.call({ op: 'snapPinnedRead' });
    assert.equal(r.error, undefined, r.error?.message);
    return r.ok as { version: number; members: Array<{ id: string; b64: string }> };
  };

  let pinned = await readPinned();
  assert.equal(pinned.version, 1);
  assert.ok(Buffer.from(pinned.members.find((m) => m.id === 'mr-a')!.b64, 'base64').equals(a1));
  assert.ok(Buffer.from(pinned.members.find((m) => m.id === 'mr-b')!.b64, 'base64').equals(b1));

  // 另一个进程（测试父进程的缓存实例）重建第二代并发布 v2。
  const a2 = genBody('gen2', 'mr-a', 0x61);
  const b2 = genBody('gen2', 'mr-b', 0x62);
  const rA2 = await completeRound(setup, 'mr-a', a2);
  const rB2 = await completeRound(setup, 'mr-b', b2);
  const v2 = await setup.publishBuildSnapshot(build, [
    { artifactId: 'mr-a', round: rA2 },
    { artifactId: 'mr-b', round: rB2 },
  ]);
  assert.equal(v2.version, 2);

  // 旧进程手里的句柄仍固定 v1：多次分次读取都是旧正文，不受重建/发布影响。
  for (let i = 0; i < 3; i++) {
    pinned = await readPinned();
    assert.equal(pinned.version, 1);
    assert.ok(
      Buffer.from(pinned.members.find((m) => m.id === 'mr-a')!.b64, 'base64').equals(a1),
    );
    assert.ok(
      Buffer.from(pinned.members.find((m) => m.id === 'mr-b')!.b64, 'base64').equals(b1),
    );
  }

  // 全新读者进程打开当前版 => 只能读到完整 v2。
  const fresh = await openWorker(root);
  const freshRead = await fresh.call({ op: 'snapReadAll', build });
  assert.equal(freshRead.error, undefined, freshRead.error?.message);
  const freshOk = freshRead.ok as {
    version: number;
    members: Array<{ artifactId: string; b64: string }>;
  };
  assert.equal(freshOk.version, 2);
  assert.ok(
    Buffer.from(freshOk.members.find((m) => m.artifactId === 'mr-a')!.b64, 'base64').equals(a2),
  );
  assert.ok(
    Buffer.from(freshOk.members.find((m) => m.artifactId === 'mr-b')!.b64, 'base64').equals(b2),
  );

  // 旧句柄的整版租约仍保护 v1 全部成员：强需求回收也不能删掉它们。
  const guard = await ArtifactCache.open({
    root,
    capacityBytes: 10_000,
    stagingTtlMs: 60_000,
  });
  const reap = await guard.pruneNow(10_000);
  assert.ok(!reap.reapedRounds.some((n) => n.includes('mr-a')));
  assert.ok(!reap.reapedRounds.some((n) => n.includes('mr-b')));
  guard.close();

  // 旧读者关闭句柄释放租约并优雅退出。
  const closeReply = await oldReader.call({ op: 'snapPinnedClose' });
  assert.equal(closeReply.error, undefined, closeReply.error?.message);
  await oldReader.gracefulStop();
  await fresh.gracefulStop();
  setup.close();
});

test('进程强杀（确定性切换窗口）：清单落盘后指针切换前被杀，读者只打开完整旧版，新版随后可发布', async () => {
  const root = newRoot('ac-snap-kill-window-');
  const setup = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const build = 'kill-window';

  const a1 = genBody('gen1', 'kw-a', 0x61);
  const b1 = genBody('gen1', 'kw-b', 0x62);
  const rA1 = await completeRound(setup, 'kw-a', a1);
  const rB1 = await completeRound(setup, 'kw-b', b1);
  const v1 = await setup.publishBuildSnapshot(build, [
    { artifactId: 'kw-a', round: rA1 },
    { artifactId: 'kw-b', round: rB1 },
  ]);
  assert.equal(v1.version, 1);

  // 第二代轮次（重建后的新正文）。
  const a2 = genBody('gen2', 'kw-a', 0x61);
  const b2 = genBody('gen2', 'kw-b', 0x62);
  const rA2 = await completeRound(setup, 'kw-a', a2);
  const rB2 = await completeRound(setup, 'kw-b', b2);

  // 持续探针读者：在发布切换前后反复“打开整版 → 全成员完整读取 → 关闭”。
  const prober = await openWorker(root);
  const probePromise = prober.call({ op: 'snapProbe', build, iterations: 40 });

  // 发布者：把 v2 清单落盘后，在指针切换前的钩子窗口停留 1.5s（持锁）。
  const pub = await openWorker(root);
  pub.send({
    op: 'snapPublish',
    build,
    members: [
      { artifactId: 'kw-a', round: rA2 },
      { artifactId: 'kw-b', round: rB2 },
    ],
    holdBeforePointerMs: 1500,
  });

  // 等 v2 清单原子可见 —— 发布者此刻正处在“切换窗口”内。
  const v2Manifest = join(root, 'builds', build, 'versions', 'v0000000002.json');
  await waitUntil(() => existsSync(v2Manifest), 5_000, 'v2 快照清单落盘');

  // 切换途中强杀发布进程。
  pub.kill();
  await waitUntil(() => pub.isDead, 3_000, '发布进程被 SIGKILL');

  // 指针尚未翻转：磁盘上的当前版仍是完整 v1。
  const pointerPath = join(root, 'builds', build, 'current.json');
  const pointer = JSON.parse(readFileSync(pointerPath, 'utf8')) as { version: number };
  assert.equal(pointer.version, 1);

  // 探针的全部采样都必须是完整且同源的 v1（锁被强杀后由陈旧锁接管恢复）。
  const probeReply = await probePromise;
  assert.equal(probeReply.error, undefined, probeReply.error?.message);
  const samples = (probeReply.ok as { samples: ProbeSample[] }).samples;
  assert.equal(samples.length, 40);
  const gens = new Map<string, Record<string, Buffer>>([
    ['gen1', { 'kw-a': a1, 'kw-b': b1 }],
  ]);
  for (const s of samples) {
    assert.equal(s.version, 1);
    assertSampleCoherent(s, gens, ['kw-a', 'kw-b']);
  }
  await prober.gracefulStop();

  // 崩溃留下的 v2 是完整但未切指针的孤儿清单；重新发布同一组轮次时
  // 版本号扫描跳过孤儿 v2（永不复用），提交为 v3 并切换指针。
  const committed = await setup.publishBuildSnapshot(build, [
    { artifactId: 'kw-a', round: rA2 },
    { artifactId: 'kw-b', round: rB2 },
  ]);
  assert.equal(committed.version, 3);
  assert.equal(
    (JSON.parse(readFileSync(pointerPath, 'utf8')) as { version: number }).version,
    3,
  );

  // 全新独立读进程打开 => 完整新版 gen2。
  const reader = await openWorker(root);
  const readAll = await reader.call({ op: 'snapReadAll', build });
  assert.equal(readAll.error, undefined, readAll.error?.message);
  const ok = readAll.ok as {
    version: number;
    members: Array<{ artifactId: string; b64: string }>;
  };
  assert.equal(ok.version, 3);
  assert.ok(
    Buffer.from(ok.members.find((m) => m.artifactId === 'kw-a')!.b64, 'base64').equals(a2),
  );
  assert.ok(
    Buffer.from(ok.members.find((m) => m.artifactId === 'kw-b')!.b64, 'base64').equals(b2),
  );
  await reader.gracefulStop();

  // 父进程实例同样读到 v3；孤儿 v2 按显式版本号打开也是完整 gen2。
  const view3 = await setup.openBuildSnapshot(build);
  assert.equal(view3.version, 3);
  assert.ok((await view3.read('kw-a')).equals(a2));
  await view3.close();
  const orphanView = await setup.openBuildSnapshot(build, 2);
  assert.equal(orphanView.version, 2);
  assert.ok((await orphanView.read('kw-b')).equals(b2));
  await orphanView.close();

  setup.close();
});

test('进程强杀（随机窗口连续多代）：每个读者打开的版本都完整、组内同源', async () => {
  const root = newRoot('ac-snap-random-kill-');
  const setup = await ArtifactCache.open({
    root,
    capacityBytes: 1 << 20,
    stagingTtlMs: 60_000,
  });
  const build = 'random-snap';
  const memberIds: [string, string] = ['ra-a', 'ra-b'];
  const gens = new Map<string, Record<string, Buffer>>();

  // gen1 作为初始已提交版本 v1。
  const a1 = genBody('gen1', 'ra-a', 0x61);
  const b1 = genBody('gen1', 'ra-b', 0x62);
  const rA1 = await completeRound(setup, 'ra-a', a1);
  const rB1 = await completeRound(setup, 'ra-b', b1);
  gens.set('gen1', { 'ra-a': a1, 'ra-b': b1 });
  await setup.publishBuildSnapshot(build, [
    { artifactId: 'ra-a', round: rA1 },
    { artifactId: 'ra-b', round: rB1 },
  ]);

  for (let k = 2; k <= 4; k++) {
    const tag = `gen${k}`;
    const a = genBody(tag, 'ra-a', 0x61);
    const b = genBody(tag, 'ra-b', 0x62);
    const rA = await completeRound(setup, 'ra-a', a);
    const rB = await completeRound(setup, 'ra-b', b);
    gens.set(tag, { 'ra-a': a, 'ra-b': b });

    // 两个探针在强杀前后持续采样当前指针。
    const probes = await Promise.all([openWorker(root), openWorker(root)]);
    const probeCalls = probes.map((w) =>
      w.call({ op: 'snapProbe', build, iterations: 12 }),
    );

    // 发布者发出命令后立刻 SIGKILL：可能落在命令到达前、整组验证中、
    // 清单落盘后、指针切换中或切换完成后的任意窗口。
    const pub = await openWorker(root);
    pub.send({
      op: 'snapPublish',
      build,
      members: [
        { artifactId: 'ra-a', round: rA },
        { artifactId: 'ra-b', round: rB },
      ],
    });
    pub.kill();
    await waitUntil(() => pub.isDead, 3_000, `第 ${k} 代发布进程退出`);

    const replies = await Promise.all(probeCalls);
    for (const reply of replies) {
      assert.equal(reply.error, undefined, reply.error?.message);
      const samples = (reply.ok as { samples: ProbeSample[] }).samples;
      assert.ok(samples.length > 0);
      for (const s of samples) assertSampleCoherent(s, gens, memberIds);
    }
    for (const w of probes) await w.gracefulStop();

    // 无论被杀的发布走到哪个窗口，父进程把本代确定性提交一次，
    // 使后续周期从已知完整版本继续（若被杀发布已切指针，这里会再发
    // 一个同内容的新版本，读者看到的正文仍是本代）。
    await setup.publishBuildSnapshot(build, [
      { artifactId: 'ra-a', round: rA },
      { artifactId: 'ra-b', round: rB },
    ]);

    // 独立新进程读当前版：必须是本代完整正文。
    const reader = await openWorker(root);
    const rr = await reader.call({ op: 'snapReadAll', build });
    assert.equal(rr.error, undefined, rr.error?.message);
    const ok = rr.ok as {
      version: number;
      members: Array<{ artifactId: string; b64: string }>;
    };
    assert.ok(
      Buffer.from(ok.members.find((m) => m.artifactId === 'ra-a')!.b64, 'base64').equals(a),
      `第 ${k} 代读者应读到 ra-a 新正文`,
    );
    assert.ok(
      Buffer.from(ok.members.find((m) => m.artifactId === 'ra-b')!.b64, 'base64').equals(b),
      `第 ${k} 代读者应读到 ra-b 新正文`,
    );
    await reader.gracefulStop();
  }

  setup.close();
});

test('容量回收：持有整版租约的读进程被 SIGKILL 后保护解除，整版成员可回收并导致之后打开未命中', async () => {
  const root = newRoot('ac-snap-lease-kill-');
  const cap = 10_000;
  const setup = await ArtifactCache.open({ root, capacityBytes: cap, stagingTtlMs: 60_000 });
  const bodyA = Buffer.from('snap-lease-member-a-' + 'q'.repeat(160));
  const bodyB = Buffer.from('snap-lease-member-b-' + 'r'.repeat(160));
  const rA = await completeRound(setup, 'sl-a', bodyA);
  const rB = await completeRound(setup, 'sl-b', bodyB);
  await setup.publishBuildSnapshot('lease-build', [
    { artifactId: 'sl-a', round: rA },
    { artifactId: 'sl-b', round: rB },
  ]);

  // 独立读进程打开快照并持有整版租约（回复 holding 后睡眠）。
  const holder = await openWorker(root, cap);
  const holdingPromise = holder.call({
    op: 'snapHold',
    build: 'lease-build',
    holdMs: 30_000,
  });
  const holding = await holdingPromise;
  assert.equal(holding.error, undefined, holding.error?.message);
  assert.ok((holding.ok as { holding?: boolean }).holding);

  // 租约文件已落盘，且一条记录覆盖全部两个成员。
  const readsDirPath = join(root, 'reads');
  const leaseFiles = readdirSync(readsDirPath).filter(
    (f) => f.startsWith('snap-lease-') && f.endsWith('.json'),
  );
  assert.equal(leaseFiles.length, 1);
  const leaseRec = JSON.parse(
    readFileSync(join(readsDirPath, leaseFiles[0]!), 'utf8'),
  ) as { kind: string; pid: number; artifactIds: string[] };
  assert.equal(leaseRec.kind, 'build-snapshot');
  assert.equal(leaseRec.pid, holder.pid);
  assert.deepEqual([...leaseRec.artifactIds].sort(), ['sl-a', 'sl-b']);

  // 父进程另开缓存实例强制回收：活跃快照租约保护整版全部成员。
  const guard = await ArtifactCache.open({
    root,
    capacityBytes: cap,
    stagingTtlMs: 60_000,
  });
  let reap = await guard.pruneNow(cap);
  assert.ok(!reap.reapedRounds.some((n) => n.includes('sl-a')));
  assert.ok(!reap.reapedRounds.some((n) => n.includes('sl-b')));
  assert.ok(
    existsSync(join(root, 'artifacts', 'sl-a', `r${String(rA).padStart(10, '0')}`, 'body.bin')),
  );
  assert.ok(
    existsSync(join(root, 'artifacts', 'sl-b', `r${String(rB).padStart(10, '0')}`, 'body.bin')),
  );

  // 读进程被强杀（模拟读进程崩溃/被 OOM 杀掉）。
  holder.kill();
  await waitUntil(() => holder.isDead, 3_000, '快照读进程退出');

  // 下次回收经 pid+starttime 确认持有者死亡、清除租约，随后整版成员被回收。
  reap = await guard.pruneNow(cap);
  assert.ok(reap.reapedRounds.some((n) => n.includes('sl-a')), `应回收 sl-a：${reap.reapedRounds.join(',')}`);
  assert.ok(reap.reapedRounds.some((n) => n.includes('sl-b')), `应回收 sl-b：${reap.reapedRounds.join(',')}`);
  assert.ok(!existsSync(join(root, 'artifacts', 'sl-a')));
  assert.ok(!existsSync(join(root, 'artifacts', 'sl-b')));
  assert.equal(
    readdirSync(readsDirPath).filter((f) => f.startsWith('snap-lease-')).length,
    0,
  );

  // 未再被保护的快照之后打开 => 整版未命中。
  await assert.rejects(
    () => guard.openBuildSnapshot('lease-build'),
    SnapshotUnavailableError,
  );

  guard.close();
  setup.close();
});
