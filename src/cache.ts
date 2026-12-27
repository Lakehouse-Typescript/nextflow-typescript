import { mkdir, mkdtemp, readFile, stat } from 'node:fs/promises';
import { join, relative, resolve } from 'node:path';
import { atomicCopy, atomicWrite, digest, file, inside, validateOutput } from './files.js';
import { decode, encode, hashOf } from './values.js';

interface Manifest {
  key: string;
  dir: string;
  attempt: number;
  commandHash?: string;
  value: ReturnType<typeof encode>;
  files: [string, string][];
}

export async function inspectOutput(dir: string, output: unknown) {
  const paths = new Set<string>();
  const value = encode(output, paths);
  const files: [string, string][] = [];
  for (const path of paths) {
    await validateOutput(dir, path);
    files.push([path, await digest(path)]);
  }
  return { value, files };
}

export class TaskStore {
  readonly root: string;
  private readonly published = new Map<string, string>();
  constructor(root: string) {
    this.root = resolve(root);
  }

  private manifest(key: string) {
    return join(this.root, '.nextflow-ts', 'cache', key + '.json');
  }

  async directory(key: string) {
    const parent = join(this.root, key.slice(0, 2));
    await mkdir(parent, { recursive: true });
    return mkdtemp(join(parent, key.slice(2, 18) + '-'));
  }

  async save(data: Manifest) {
    await atomicWrite(this.manifest(data.key), JSON.stringify({ data, checksum: hashOf(data) }));
  }

  async lookup(key: string) {
    try {
      const { data, checksum } = JSON.parse(await readFile(this.manifest(key), 'utf8')) as {
        data: Manifest;
        checksum: string;
      };
      if (data.key !== key || checksum !== hashOf(data) || !inside(this.root, data.dir)) return;
      if (!(await stat(data.dir)).isDirectory()) return;
      const files = new Map(data.files);
      for (const [path, hash] of files) {
        await validateOutput(data.dir, path);
        if ((await digest(path)) !== hash) return;
      }
      const output = decode(data.value, (path) => {
        if (!files.has(path)) throw new Error('Missing cached file');
        return file(path);
      });
      return {
        dir: data.dir,
        output,
        files: data.files,
        commandHash: data.commandHash,
        attempt: data.attempt,
      };
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code && !['ENOENT', 'ENOTDIR', 'EISDIR', 'ELOOP'].includes(code)) throw error;
      return;
    }
  }

  async publish(dir: string, files: [string, string][], target: string) {
    for (const [source] of files) {
      const destination = resolve(target, relative(dir, source));
      const previous = this.published.get(destination);
      if (previous && previous !== source)
        throw new Error('Two tasks publish the same output: ' + destination);
      this.published.set(destination, source);
      if (destination !== source) await atomicCopy(source, destination);
    }
  }
}
