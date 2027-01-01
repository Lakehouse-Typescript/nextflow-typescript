import { findFiles, pairKey, textChunks, type FileRef, type PathOptions } from './files.js';
import { Session, arrayOf, isReaderClosed, merge, positive, type Awaitable } from './streams.js';
import { groupTuples, pairTuples, type By, type GroupOptions, type JoinOptions } from './tuples.js';
import { keyOf } from './values.js';

export type ChannelKind = 'queue' | 'value';
type Transform<T, R> = (input: AsyncIterableIterator<T>) => AsyncIterable<R>;
type Flat<T> = T extends readonly (infer U)[] ? U : T;
type Flatten<T> = T extends readonly (infer U)[] ? Flatten<U> : T;
type Row<T> = T extends readonly unknown[] ? T : [T];
type Grouped<T> = T extends readonly [infer K, ...infer R]
  ? [K, ...{ [P in keyof R]: R[P][] }]
  : unknown[];
type Joined<T, U> = T extends readonly [unknown, ...unknown[]]
  ? U extends readonly [unknown, ...infer R]
    ? [...T, ...R]
    : unknown[]
  : unknown[];
type Item<T> = T extends Channel<infer U> ? U : T;
type Inputs<T extends readonly unknown[]> = { -readonly [K in keyof T]: Item<T[K]> };

export function tuple<T extends unknown[]>(...items: T): T {
  return items;
}

export interface SplitTextOptions {
  by?: number;
}

export class Channel<T> implements AsyncIterable<T> {
  readonly dependencies: ReadonlySet<string>;
  constructor(
    readonly kind: ChannelKind,
    readonly open: (session: Session) => AsyncIterable<T>,
    dependencies: Iterable<string> = [],
  ) {
    this.dependencies = new Set(dependencies);
  }

  async *[Symbol.asyncIterator]() {
    const session = new Session();
    try {
      yield* session.read(this);
    } finally {
      await session.close();
    }
  }

  toArray(): Promise<T[]> {
    return arrayOf(this);
  }

  private transform<R>(op: Transform<T, R>, kind: ChannelKind = 'queue') {
    return new Channel<R>(kind, (session) => op(session.read(this)), this.dependencies);
  }

  map<R>(fn: (item: T) => Awaitable<R>): Channel<NonNullable<R>> {
    return this.transform(async function* (source) {
      for await (const item of source) {
        const result = await fn(item);
        if (result != null) yield result as NonNullable<R>;
      }
    }, this.kind);
  }

  filter<S extends T>(test: (item: T) => item is S): Channel<S>;
  filter(test: (item: T) => Awaitable<boolean>): Channel<T>;
  filter(test: (item: T) => Awaitable<boolean>) {
    return this.transform(async function* (source) {
      for await (const item of source) if (await test(item)) yield item;
    }, this.kind);
  }

  flatMap<R>(fn: (item: T) => Awaitable<Iterable<R> | AsyncIterable<R>>): Channel<R> {
    return this.transform(async function* (source) {
      for await (const item of source) yield* await fn(item);
    });
  }

  flatten(): Channel<Flatten<T>> {
    return this.flatMap(
      (item) => (Array.isArray(item) ? item.flat(Infinity) : [item]) as Flatten<T>[],
    );
  }

  splitText(this: Channel<string | FileRef>, options: SplitTextOptions = {}): Channel<string> {
    const size = positive(options.by ?? 1, 'by');
    return this.flatMap((input) => textChunks(input, size));
  }

  view(write: (item: T) => Awaitable<unknown> = (item) => console.log(item)): Channel<T> {
    return this.transform(async function* (source) {
      for await (const item of source) {
        await write(item);
        yield item;
      }
    }, this.kind);
  }

  take(count: number): Channel<T> {
    if (!Number.isSafeInteger(count) || count < 0)
      throw new RangeError('take expects a nonnegative integer');
    return this.transform(async function* (source) {
      if (!count) {
        await source.return?.();
        return;
      }
      let taken = 0;
      for await (const item of source) {
        yield item;
        if (++taken === count) break;
      }
    });
  }

  first(): Channel<T> {
    return this.transform(async function* (source) {
      for await (const item of source) {
        yield item;
        break;
      }
    }, 'value');
  }

  last(): Channel<T> {
    return this.transform(async function* (source) {
      let found = false;
      let last!: T;
      for await (const item of source) {
        found = true;
        last = item;
      }
      if (found) yield last;
    }, 'value');
  }

  ifEmpty<R>(fallback: R | (() => Awaitable<R>)): Channel<T | R> {
    return this.transform<T | R>(async function* (source) {
      let found = false;
      for await (const item of source) {
        found = true;
        yield item;
      }
      if (!found)
        yield typeof fallback === 'function' ? await (fallback as () => Awaitable<R>)() : fallback;
    }, this.kind);
  }

  unique(key: (item: T) => unknown = (item) => item): Channel<T> {
    return this.transform(async function* (source) {
      const seen = new Set<string>();
      for await (const item of source) {
        const k = keyOf(key(item));
        if (!seen.has(k)) {
          seen.add(k);
          yield item;
        }
      }
    });
  }

  distinct(key: (item: T) => unknown = (item) => item): Channel<T> {
    return this.transform(async function* (source) {
      let last: string | undefined;
      for await (const item of source) {
        const k = keyOf(key(item));
        if (last !== k) {
          last = k;
          yield item;
        }
      }
    });
  }

  collate(size: number, remainder = true): Channel<T[]> {
    positive(size, 'size');
    return this.transform(async function* (source) {
      let batch: T[] = [];
      for await (const item of source) {
        batch.push(item);
        if (batch.length === size) {
          yield batch;
          batch = [];
        }
      }
      if (batch.length && remainder) yield batch;
    });
  }

  reduce<R>(seed: R, fn: (acc: R, item: T) => Awaitable<R>): Channel<R> {
    return this.transform(async function* (source) {
      let value = seed;
      for await (const item of source) value = await fn(value, item);
      yield value;
    }, 'value');
  }

  count(): Channel<number> {
    return this.reduce(0, (count) => count + 1);
  }
  sum(this: Channel<number>): Channel<number> {
    return this.reduce(0, (sum, n) => sum + n);
  }

  toList(): Channel<T[]> {
    return this.transform(async function* (source) {
      yield await arrayOf(source);
    }, 'value');
  }

  collect(options: { flat: false }): Channel<T[]>;
  collect(options?: { flat?: true }): Channel<Flat<T>[]>;
  collect(options: { flat?: boolean } = {}): Channel<unknown[]> {
    return this.transform(async function* (source) {
      const values = await arrayOf(source);
      if (values.length) yield options.flat === false ? values : values.flat();
    }, 'value');
  }

  toSortedList(compare?: (a: T, b: T) => number): Channel<T[]> {
    return this.toList().map((items) =>
      items.sort(compare ?? ((a, b) => (a < b ? -1 : a > b ? 1 : 0))),
    );
  }

  branch<K extends string>(
    cases: Record<K, (item: T) => Awaitable<boolean>>,
  ): Record<K, Channel<T>> {
    const labels = Object.keys(cases) as K[];
    const routed = this.map(async (item) => {
      for (const key of labels) if (await cases[key](item)) return { key, item };
      return null;
    });
    return Object.fromEntries(
      labels.map((key) => [
        key,
        routed.transform(async function* (rows) {
          for await (const row of rows) if (row.key === key) yield row.item;
        }, this.kind),
      ]),
    ) as Record<K, Channel<T>>;
  }

  concat(...others: Channel<T>[]): Channel<T> {
    const sources = [this, ...others];
    return new Channel(
      'queue',
      (session) => {
        const inputs = sources.map((source) => session.read(source));
        return (async function* () {
          for (const input of inputs) yield* input;
        })();
      },
      dependencies(sources),
    );
  }

  mix(...others: Channel<T>[]): Channel<T> {
    const sources = [this, ...others];
    return new Channel(
      'queue',
      (session) => {
        const inputs = sources.map((source) => session.read(source));
        return (async function* () {
          for await (const { value } of merge(inputs)) yield value;
        })();
      },
      dependencies(sources),
    );
  }

  groupTuple(options?: Omit<GroupOptions, 'by'>): Channel<Grouped<T>>;
  groupTuple(options: GroupOptions): Channel<unknown[]>;
  groupTuple(options: GroupOptions = {}): Channel<unknown[]> {
    return this.transform((source) => groupTuples(source, options));
  }

  join<U>(
    right: Channel<U>,
    options?: Omit<JoinOptions, 'by' | 'remainder'>,
  ): Channel<Joined<T, U>>;
  join<U>(right: Channel<U>, options: JoinOptions): Channel<unknown[]>;
  join<U>(right: Channel<U>, options: JoinOptions = {}): Channel<unknown[]> {
    return new Channel(
      'queue',
      (session) => pairTuples(session.read(this), session.read(right), options, false),
      dependencies([this, right]),
    );
  }

  combine<U>(right: Channel<U>): Channel<[...Row<T>, ...Row<U>]>;
  combine<U>(right: Channel<U>, options: { by: By }): Channel<unknown[]>;
  combine<U>(right: Channel<U>, options: { by?: By } = {}): Channel<unknown[]> {
    return new Channel(
      'queue',
      (session) => pairTuples(session.read(this), session.read(right), options, true),
      dependencies([this, right]),
    );
  }
}

function dependencies(sources: Channel<unknown>[]) {
  return sources.flatMap((source) => [...source.dependencies]);
}

export function asChannel<T>(input: Channel<T> | T): Channel<T> {
  return input instanceof Channel ? input : channel.value(input);
}

async function* zipInputs(inputs: AsyncIterableIterator<unknown>[], kinds: ChannelKind[]) {
  const row: unknown[] = [];
  let closing: Promise<unknown> | undefined;
  const close = () => (closing ??= Promise.allSettled(inputs.map((input) => input.return?.())));
  try {
    do {
      await Promise.all(
        inputs.map(async (input, i) => {
          if (kinds[i] === 'value' && i in row) return;
          try {
            const item = await input.next();
            // Stop pending pulls immediately, then observe their outcomes so
            // a concurrent producer failure still reaches the consumer.
            if (item.done) return close();
            row[i] = item.value;
          } catch (error) {
            if (!closing || !isReaderClosed(error)) throw error;
          }
        }),
      );
      if (closing) return;
      yield [...row];
    } while (kinds.includes('queue'));
  } finally {
    await close();
  }
}

export const channel = {
  of<T>(...items: T[]): Channel<T> {
    return channel.fromList(items);
  },
  fromList<T>(items: Iterable<T> | AsyncIterable<T>): Channel<T> {
    return new Channel<T>('queue', async function* () {
      yield* items;
    });
  },
  from<T>(create: (signal: AbortSignal) => Iterable<T> | AsyncIterable<T>): Channel<T> {
    return new Channel<T>('queue', async function* (session) {
      yield* create(session.signal);
    });
  },
  value<T>(item: T): Channel<T> {
    return new Channel<T>('value', async function* () {
      yield item;
    });
  },
  empty<T = never>(): Channel<T> {
    return channel.fromList<T>([]);
  },
  fromPath(pattern: string | readonly string[], options: PathOptions = {}): Channel<FileRef> {
    return channel.from(() => findFiles(pattern, options));
  },
  fromFilePairs(
    pattern: string,
    options: PathOptions & { size?: number; key?: (input: FileRef) => string } = {},
  ): Channel<[string, FileRef[]]> {
    const size = options.size === -1 ? -1 : positive(options.size ?? 2, 'size');
    const key = options.key ?? pairKey(pattern);
    const files = channel.fromPath(pattern, options);
    return files
      .map((input) => tuple(key(input), input))
      .groupTuple()
      .filter(([, items]) => size === -1 || items.length === size);
  },
  zip<T extends readonly unknown[]>(...inputs: T): Channel<Inputs<T>> {
    const sources = inputs.map((input) => asChannel(input));
    const kinds = sources.map((source) => source.kind);
    return new Channel<Inputs<T>>(
      kinds.includes('queue') ? 'queue' : 'value',
      (session) =>
        zipInputs(
          sources.map((source) => session.read(source)),
          kinds,
        ) as AsyncIterable<Inputs<T>>,
      dependencies(sources),
    );
  },
};
