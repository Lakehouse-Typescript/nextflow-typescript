import { merge, positive } from './streams.js';
import { keyOf } from './values.js';

export type By = number | readonly number[];
export interface GroupOptions {
  by?: By;
  size?: number;
  remainder?: boolean;
}
export interface JoinOptions {
  by?: By;
  remainder?: boolean;
  failOnDuplicate?: boolean;
  failOnMismatch?: boolean;
}

function columns(by: By = 0) {
  const indices = typeof by === 'number' ? [by] : [...by];
  if (
    !indices.length ||
    new Set(indices).size !== indices.length ||
    indices.some((i) => !Number.isSafeInteger(i) || i < 0)
  ) {
    throw new RangeError('by must select distinct nonnegative column indices');
  }
  return indices;
}

function parts(item: unknown, indices: number[]) {
  if (!Array.isArray(item) || indices.some((i) => i >= item.length))
    throw new TypeError('Expected a tuple containing the selected columns');
  const keys = indices.map((i) => item[i]);
  return { key: keyOf(keys), keys, rest: item.filter((_, i) => !indices.includes(i)) as unknown[] };
}

export async function* groupTuples(source: AsyncIterable<unknown>, options: GroupOptions) {
  const indices = columns(options.by);
  const size = options.size === undefined ? undefined : positive(options.size, 'size');
  const groups = new Map<string, { row: unknown[]; count: number }>();
  let width: number | undefined;
  for await (const item of source) {
    const { key } = parts(item, indices);
    const tuple = item as unknown[];
    width ??= tuple.length;
    if (width !== tuple.length) throw new Error('Expected tuples with the same number of columns');
    const group = groups.get(key) ?? {
      row: tuple.map((v, i) => (indices.includes(i) ? v : [])),
      count: 0,
    };
    tuple.forEach((value, i) => {
      if (!indices.includes(i)) (group.row[i] as unknown[]).push(value);
    });
    if (++group.count === size) {
      groups.delete(key);
      yield group.row;
    } else groups.set(key, group);
  }
  if (!size || options.remainder) for (const group of groups.values()) yield group.row;
}

export async function* pairTuples(
  left: AsyncIterableIterator<unknown>,
  right: AsyncIterableIterator<unknown>,
  options: JoinOptions,
  combine: boolean,
) {
  if (options.remainder && options.failOnMismatch)
    throw new Error('Choose either remainder or failOnMismatch');
  const indices = columns(options.by);
  const waiting = [
    new Map<string, ReturnType<typeof parts>[]>(),
    new Map<string, ReturnType<typeof parts>[]>(),
  ] as const;
  const seen = [new Set<string>(), new Set<string>()] as const;
  const widths: number[] = [];
  for await (const { index, value } of merge([left, right])) {
    const side = index === 0 ? 0 : 1;
    const other = side === 1 ? 0 : 1;
    const item =
      combine && options.by === undefined
        ? { key: '', keys: [], rest: Array.isArray(value) ? value : [value] }
        : parts(value, indices);
    const { key, keys, rest } = item;
    if (options.remainder) {
      widths[side] ??= rest.length;
      if (widths[side] !== rest.length)
        throw new Error(
          'Expected tuples with the same number of columns on each side of a padded join',
        );
    }
    if (options.failOnDuplicate) {
      if (seen[side].has(key)) throw new Error('Duplicate key: ' + key);
      seen[side].add(key);
    }
    const matches = waiting[other].get(key);
    if (matches?.length) {
      for (const match of matches) {
        yield side === 0 ? [...keys, ...rest, ...match.rest] : [...keys, ...match.rest, ...rest];
        if (!combine) break;
      }
      if (!combine) {
        matches.shift();
        if (!matches.length) waiting[other].delete(key);
        continue;
      }
    }
    const queue = waiting[side].get(key) ?? [];
    queue.push(item);
    waiting[side].set(key, queue);
  }
  if (combine) return;
  for (const side of [0, 1] as const) {
    for (const queue of waiting[side].values()) {
      for (const { keys, key, rest } of queue) {
        if (options.failOnMismatch) throw new Error('Unmatched key: ' + key);
        if (options.remainder) {
          const missing = Array(widths[1 - side] ?? 1).fill(null);
          yield side === 0 ? [...keys, ...rest, ...missing] : [...keys, ...missing, ...rest];
        }
      }
    }
  }
}
