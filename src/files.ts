import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import {
  copyFile,
  glob,
  mkdir,
  readFile,
  realpath,
  rename,
  rm,
  stat,
  writeFile,
} from 'node:fs/promises';
import { basename, dirname, isAbsolute, matchesGlob, relative, resolve, sep } from 'node:path';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';

export class FileRef {
  readonly path: string;

  constructor(path: string) {
    if (!path) throw new TypeError('A file path is required');
    this.path = resolve(path);
  }

  get name() {
    return basename(this.path);
  }
  text() {
    return readFile(this.path, 'utf8');
  }
  toString() {
    return this.path;
  }
  toJSON() {
    return this.path;
  }
}

export function file(path: string): FileRef {
  return new FileRef(path);
}

export async function* textChunks(input: string | FileRef, size: number) {
  const stream = input instanceof FileRef ? createReadStream(input.path) : Readable.from([input]);
  const lines = createInterface({ input: stream, crlfDelay: Infinity });
  let group: string[] = [];
  try {
    for await (const line of lines) {
      group.push(line);
      if (group.length === size) {
        yield group.join('\n') + '\n';
        group = [];
      }
    }
    if (group.length) yield group.join('\n') + '\n';
  } finally {
    lines.close();
    stream.destroy();
  }
}

export interface PathOptions {
  cwd?: string;
  checkIfExists?: boolean;
}

export function pairKey(pattern: string) {
  const name = basename(pattern);
  const star = name.lastIndexOf('*');
  if (star < 0) throw new Error('Provide a filename pattern containing * or a custom key function');
  const suffix = name.slice(star + 1);
  return (input: FileRef) => {
    const filename = input.name;
    if (!suffix) return filename;
    for (let i = filename.length - 1; i >= 0; i--) {
      if (matchesGlob(filename.slice(i), suffix))
        return filename.slice(0, i).replace(/[-_.]+$/, '');
    }
    throw new Error('Could not derive a pair key for ' + filename);
  };
}

export async function* findFiles(pattern: string | readonly string[], options: PathOptions = {}) {
  const cwd = resolve(options.cwd ?? '.');
  const files = new Set<string>();
  for (const entry of typeof pattern === 'string' ? [pattern] : pattern) {
    let found = false;
    for await (const match of glob(entry, { cwd })) {
      const absolute = resolve(cwd, match);
      if ((await stat(absolute)).isFile()) {
        files.add(absolute);
        found = true;
      }
    }
    if (!found && options.checkIfExists) throw new Error('No files match ' + entry);
  }
  for (const path of [...files].sort()) yield file(path);
}

export function inside(root: string, path: string): boolean {
  const rel = relative(root, path);
  return rel !== '' && rel !== '..' && !rel.startsWith('..' + sep) && !isAbsolute(rel);
}

export function outputFile(dir: string, path: string): FileRef {
  const result = file(resolve(dir, path));
  if (isAbsolute(path) || !inside(dir, result.path))
    throw new Error('Output must be a relative file in the task directory: ' + path);
  return result;
}

export async function validateOutput(dir: string, path: string) {
  if (
    !inside(dir, path) ||
    !inside(await realpath(dir), await realpath(path)) ||
    !(await stat(path)).isFile()
  ) {
    throw new Error('Expected an output file in the task directory: ' + path);
  }
}

export async function digest(path: string): Promise<string> {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest('hex');
}

export async function atomicWrite(path: string, data: string) {
  const temp = path + '.' + randomUUID() + '.tmp';
  await mkdir(dirname(path), { recursive: true });
  try {
    await writeFile(temp, data);
    await rename(temp, path);
  } finally {
    await rm(temp, { force: true });
  }
}

export async function atomicCopy(source: string, path: string) {
  await mkdir(dirname(path), { recursive: true });
  const temp = path + '.' + randomUUID() + '.tmp';
  try {
    await copyFile(source, temp);
    await rename(temp, path);
  } finally {
    await rm(temp, { force: true });
  }
}
