import { createHash } from 'node:crypto';
import { copyFile } from 'node:fs/promises';
import { join } from 'node:path';
import { FileRef, digest, file } from './files.js';

// Tag every composite value so ordinary object keys can never be read as
// cache metadata. This also preserves bigints and file references across runs.
type Encoded =
  | string
  | boolean
  | number
  | null
  | ['file' | 'bigint' | 'date', string]
  | ['undefined' | '-0']
  | ['array', Encoded[]]
  | ['object', [string, Encoded][]];

export function encode(
  value: unknown,
  files = new Set<string>(),
  seen = new Set<object>(),
  sortKeys = false,
): Encoded {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return value;
  if (typeof value === 'number' && Number.isFinite(value))
    return Object.is(value, -0) ? ['-0'] : value;
  if (typeof value === 'undefined') return ['undefined'];
  if (typeof value === 'bigint') return ['bigint', String(value)];
  if (value instanceof Date) return ['date', value.toISOString()];
  if (value instanceof FileRef) {
    files.add(value.path);
    return ['file', value.path];
  }
  if (
    typeof value !== 'object' ||
    (!Array.isArray(value) && Object.getPrototypeOf(value) !== Object.prototype)
  ) {
    throw new TypeError(
      'Use finite numbers, strings, booleans, bigints, dates, files, arrays or plain objects for task data',
    );
  }
  if (seen.has(value)) throw new TypeError('Cyclic task data');
  seen.add(value);
  let result: Encoded;
  if (Array.isArray(value)) {
    result = ['array', Array.from(value, (item) => encode(item, files, seen, sortKeys))];
  } else {
    const entries = Object.entries(value);
    if (sortKeys) entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    result = ['object', entries.map(([key, item]) => [key, encode(item, files, seen, sortKeys)])];
  }
  seen.delete(value);
  return result;
}

export function decode(value: Encoded, resolveFile: (path: string) => FileRef = file): unknown {
  if (!Array.isArray(value)) return value;
  switch (value[0]) {
    case 'file':
      return resolveFile(value[1]);
    case 'bigint':
      return BigInt(value[1]);
    case 'date':
      return new Date(value[1]);
    case 'undefined':
      return undefined;
    case '-0':
      return -0;
    case 'array':
      return value[1].map((item) => decode(item, resolveFile));
    case 'object':
      return Object.fromEntries(value[1].map(([key, item]) => [key, decode(item, resolveFile)]));
    default:
      throw new TypeError('Invalid cached value');
  }
}

export function keyOf(value: unknown): string {
  // Equivalent records match across producers even when property order varies.
  return JSON.stringify(encode(value, undefined, undefined, true));
}

export function hashOf(value: unknown): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

export async function prepareInput<T>(input: T) {
  const files = new Set<string>();
  const encoded = encode(input, files);
  const names = new Map<string, string>();
  const hashes = new Map<string, string>();
  for (const path of files) {
    const { name } = file(path);
    if (['.command.sh', '.command.out', '.command.err', '.exitcode'].includes(name))
      throw new Error('Reserved task filename: ' + name);
    if (names.has(name)) throw new Error('Input files share a staging name: ' + name);
    names.set(name, path);
    hashes.set(path, await digest(path));
  }
  return {
    encoded,
    hashes,
    forDir(dir: string): T {
      return decode(encoded, (path) => file(join(dir, file(path).name))) as T;
    },
    async stage(dir: string) {
      for (const [name, path] of names) {
        const target = join(dir, name);
        await copyFile(path, target);
        if ((await digest(target)) !== hashes.get(path))
          throw new Error('Input changed during staging: ' + path);
      }
    },
  };
}
