import { basename, join } from 'node:path';
import { findFiles, outputFile } from './files.js';
import { arrayOf } from './streams.js';
import type { Script, TaskContext } from './types.js';
import { hashOf, prepareInput } from './values.js';

export async function render<T, R>(options: Script<T, R>, context: TaskContext<T>) {
  const script =
    typeof options.script === 'function' ? await options.script(context) : options.script;
  const stdin = typeof options.stdin === 'function' ? await options.stdin(context) : options.stdin;
  return { script, stdin, commandHash: hashOf([script, stdin]) };
}

export function taskContext<T>(
  prepared: Awaited<ReturnType<typeof prepareInput<T>>>,
  name: string,
  cpus: number,
  dir: string,
  attempt: number,
  signal: AbortSignal,
): TaskContext<T> {
  const inputs = new Set([...prepared.hashes.keys()].map((path) => join(dir, basename(path))));
  return {
    name,
    cpus,
    attempt,
    signal,
    workDir: dir,
    input: prepared.forDir(dir),
    output: (path) => outputFile(dir, path),
    async outputs(pattern, opts = {}) {
      outputFile(dir, pattern);
      const paths = (await arrayOf(findFiles(pattern, { cwd: dir }))).filter(
        (f) => !inputs.has(f.path),
      );
      if (!paths.length && !opts.optional) throw new Error('Missing output files for ' + pattern);
      return paths;
    },
  };
}
