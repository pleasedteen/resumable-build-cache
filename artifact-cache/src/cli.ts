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
 * 所有结果以单行 JSON 打印到 stdout，错误打印到 stderr 并以非零码退出。
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { ArtifactCache } from './index.js';
import { sha256 } from './util.js';
import { toError } from './util.js';

async function main(): Promise<void> {
  const [cmd, root, capacityStr, ttlStr, ...rest] = process.argv.slice(2);
  if (!cmd || !root || !capacityStr || !ttlStr) {
    throw new Error('参数不足，见文件头用法说明');
  }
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
