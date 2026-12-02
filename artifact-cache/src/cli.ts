#!/usr/bin/env node
/**
 * artifact-cache 命令行入口，便于手工验证与脚本集成。
 *
 * 用法：
 *   artifact-cache begin  <root> <capacityBytes> <stagingTtlMs> <id> <length> <digest>
 *   artifact-cache gaps   <root> <capacityBytes> <stagingTtlMs> <id>
 *   artifact-cache write  <root> <capacityBytes> <stagingTtlMs> <id> <round> <offset> <file>
 *   artifact-cache read   <root> <capacityBytes> <stagingTtlMs> <id> <outFile>
 *   artifact-cache list   <root> <capacityBytes> <stagingTtlMs>
 *   artifact-cache usage  <root> <capacityBytes> <stagingTtlMs>
 *   artifact-cache prune  <root> <capacityBytes> <stagingTtlMs> [needBytes]
 *
 * 构建快照（按构建名把一组指定的已完成轮次一次发布为新版）：
 *   artifact-cache snap-publish <root> <cap> <ttl> <build> <membersJson>
 *       membersJson 形如 [{"artifactId":"web","round":3},{"artifactId":"data","round":7}]
 *   artifact-cache snap-show    <root> <cap> <ttl> <build> [version]
 *   artifact-cache snap-read    <root> <cap> <ttl> <build> <memberId> <outFile> [version]
 *
 * 所有结果以单行 JSON 打印到 stdout，错误打印到 stderr 并以非零码退出。
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { ArtifactCache } from './index.js';
import { sha256 } from './util.js';
import { toError } from './util.js';
import type { SnapshotMemberRef } from './model.js';

async function main(): Promise<void> {
  const [cmdRaw, root, capacityStr, ttlStr, ...rest] = process.argv.slice(2);
  if (!cmdRaw || !root || !capacityStr || !ttlStr) {
    throw new Error('参数不足，见文件头用法说明');
  }
  // 快照子命令的常见别名，便于脚本/外部调用方按不同命名习惯接入。
  const CMD_ALIASES: Record<string, string> = {
    'snapshot-publish': 'snap-publish',
    'publish-snapshot': 'snap-publish',
    'snapshot-show': 'snap-show',
    'snapshot-read': 'snap-read',
  };
  const cmd = CMD_ALIASES[cmdRaw] ?? cmdRaw;
  const cache = await ArtifactCache.open({
    root,
    capacityBytes: Number(capacityStr),
    stagingTtlMs: Number(ttlStr),
  });
  try {
    switch (cmd) {
      case 'begin': {
        const [id, lengthStr, digest] = rest;
        const r = await cache.beginWrite(id!, Number(lengthStr), digest!);
        console.log(JSON.stringify(r));
        break;
      }
      case 'gaps': {
        const [id] = rest;
        console.log(JSON.stringify(await cache.queryGaps(id!)));
        break;
      }
      case 'write': {
        const [id, roundStr, offsetStr, file] = rest;
        const data = readFileSync(file!);
        const r = await cache.writeSegment(
          id!,
          Number(roundStr),
          Number(offsetStr),
          data,
          sha256(data),
        );
        console.log(JSON.stringify(r));
        break;
      }
      case 'read': {
        const [id, outFile] = rest;
        const data = await cache.read(id!);
        writeFileSync(outFile!, data);
        console.log(JSON.stringify({ ok: true, bytes: data.length }));
        break;
      }
      case 'list':
        console.log(JSON.stringify(await cache.list(), null, 2));
        break;
      case 'usage':
        console.log(JSON.stringify(await cache.usage(), null, 2));
        break;
      case 'prune': {
        const need = rest[0] ? Number(rest[0]) : 0;
        console.log(JSON.stringify(await cache.pruneNow(need), null, 2));
        break;
      }
      case 'snap-publish': {
        const [build, membersJson] = rest;
        const members = JSON.parse(membersJson!) as SnapshotMemberRef[];
        const manifest = await cache.publishBuildSnapshot(build!, members);
        console.log(JSON.stringify(manifest, null, 2));
        break;
      }
      case 'snap-show': {
        const [build, versionArg] = rest;
        const version = versionArg ? Number(versionArg) : undefined;
        // 只读清单：直接走打开流程会登记租约，CLI 一次性命令不持有句柄，
        // 因此用 readSnapshotMember 之外的方式——打开后立即关闭。
        const view = await cache.openBuildSnapshot(build!, version);
        try {
          console.log(JSON.stringify(view.manifest, null, 2));
        } finally {
          await view.close();
        }
        break;
      }
      case 'snap-read': {
        const [build, memberId, outFile, versionArg] = rest;
        const version = versionArg ? Number(versionArg) : undefined;
        const data = await cache.readSnapshotMember(build!, memberId!, version);
        writeFileSync(outFile!, data);
        console.log(
          JSON.stringify({ ok: true, build, member: memberId, version: version ?? null, bytes: data.length }),
        );
        break;
      }
      default:
        throw new Error(`未知子命令：${cmd}`);
    }
  } finally {
    cache.close();
  }
}

main().catch((e: unknown) => {
  const err = toError(e);
  process.stderr.write(`${err.name}: ${err.message}\n`);
  process.exit(1);
});
