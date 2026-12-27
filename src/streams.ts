export type Awaitable<T> = T | Promise<T>;

export function positive(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1)
    throw new RangeError(name + ' must be a positive integer');
  return value;
}

export interface Source<T> {
  open(session: Session): AsyncIterable<T>;
}

// Each reader holds its own cursor. A shared prefix becomes collectible as
// soon as every reader has advanced past it.
interface Cursor<T> {
  read?: Promise<IteratorResult<T>>;
  next?: Cursor<T>;
}

class Broadcast<T> {
  private first: Cursor<T> | undefined = {};
  private readers = 0;
  private ended = false;
  private readonly input: AsyncIterator<T>;
  private readonly signal: AbortSignal;

  constructor(source: AsyncIterable<T>, signal: AbortSignal) {
    this.input = source[Symbol.asyncIterator]();
    this.signal = signal;
  }

  subscribe(): AsyncIterableIterator<T> {
    if (!this.first) throw new Error('Connect channel consumers before starting a run');
    let cursor: Cursor<T> | undefined = this.first;
    this.readers++;
    const release = async () => {
      if (!cursor) return;
      cursor = undefined;
      if (--this.readers === 0) await this.close();
    };
    return {
      [Symbol.asyncIterator]() {
        return this;
      },
      next: async () => {
        this.signal.throwIfAborted();
        this.first = undefined;
        if (!cursor) return { done: true, value: undefined };
        const current = cursor;
        current.read ??= Promise.resolve(this.input.next());
        const result = await current.read;
        if (result.done) {
          this.ended = true;
          await release();
        } else if (cursor) {
          cursor = current.next ??= {};
        }
        return result;
      },
      return: async () => {
        await release();
        return { done: true, value: undefined };
      },
    };
  }

  async close() {
    if (this.ended) return;
    this.ended = true;
    await this.input.return?.();
  }
}

export class Session {
  private readonly streams = new Map<Source<unknown>, Broadcast<unknown>>();
  readonly signal: AbortSignal;

  constructor(signal: AbortSignal = new AbortController().signal) {
    this.signal = signal;
  }

  read<T>(source: Source<T>): AsyncIterableIterator<T> {
    let stream = this.streams.get(source) as Broadcast<T> | undefined;
    if (!stream) {
      stream = new Broadcast(source.open(this), this.signal);
      this.streams.set(source, stream);
    }
    return stream.subscribe();
  }

  async close() {
    await Promise.allSettled(Array.from(this.streams.values(), (stream) => stream.close()));
    this.streams.clear();
  }
}

export async function arrayOf<T>(source: AsyncIterable<T>): Promise<T[]> {
  const items: T[] = [];
  for await (const item of source) items.push(item);
  return items;
}

// A single waiter avoids adding a new Promise.race listener to slow tasks
// every time a different task completes.
class Events<T> {
  private readonly ready: T[] = [];
  private wake?: (value: T) => void;

  send(value: T) {
    if (this.wake) {
      const resolve = this.wake;
      this.wake = undefined;
      resolve(value);
    } else this.ready.push(value);
  }

  receive(): Promise<T> {
    if (this.ready.length) return Promise.resolve(this.ready.shift()!);
    return new Promise((resolve) => {
      this.wake = resolve;
    });
  }
}

type Failure = { kind: 'error'; error: unknown };

export async function* merge<T>(inputs: AsyncIterator<T>[]) {
  const events = new Events<Failure | { kind: 'item'; index: number; item: IteratorResult<T> }>();
  function pull(index: number) {
    inputs[index]!.next().then(
      (item) => events.send({ kind: 'item', index, item }),
      (error) => events.send({ kind: 'error', error }),
    );
  }
  let remaining = inputs.length;
  try {
    inputs.forEach((_, index) => pull(index));
    while (remaining) {
      const event = await events.receive();
      if (event.kind === 'error') throw event.error;
      if (event.item.done) remaining--;
      else {
        yield event.item.value;
        pull(event.index);
      }
    }
  } finally {
    await Promise.allSettled(inputs.map((input) => input.return?.()));
  }
}

export async function* concurrent<T, R>(
  source: AsyncIterableIterator<T>,
  limit: number,
  fair: boolean,
  controller: AbortController,
  fn: (item: T, index: number) => Promise<R>,
): AsyncGenerator<R> {
  const { signal } = controller;
  type Event =
    | Failure
    | { kind: 'input'; item: IteratorResult<T> }
    | { kind: 'result'; index: number; value: R };
  const events = new Events<Event>();
  const pending = new Set<Promise<void>>();
  const completed = new Map<number, R>();
  let reading = false;
  let ended = false;
  let submitted = 0;
  let emitted = 0;
  const fail = (error: unknown) => events.send({ kind: 'error', error });
  const abort = () => fail(signal.reason);
  signal.throwIfAborted();
  signal.addEventListener('abort', abort, { once: true });
  try {
    while (!ended || emitted < submitted) {
      if (!ended && !reading && submitted - emitted < limit) {
        reading = true;
        source.next().then((item) => events.send({ kind: 'input', item }), fail);
      }
      const event = await events.receive();
      if (event.kind === 'error') throw event.error;
      if (event.kind === 'input') {
        reading = false;
        if (event.item.done) ended = true;
        else {
          const index = submitted++;
          const job = fn(event.item.value, index).then(
            (value) => events.send({ kind: 'result', index, value }),
            fail,
          );
          pending.add(job);
          void job.then(() => pending.delete(job));
        }
      } else if (!fair) {
        emitted++;
        yield event.value;
      } else {
        completed.set(event.index, event.value);
        while (completed.has(emitted)) {
          const item = completed.get(emitted)!;
          completed.delete(emitted++);
          yield item;
        }
      }
    }
  } catch (error) {
    controller.abort(error);
    throw error;
  } finally {
    signal.removeEventListener('abort', abort);
    await Promise.allSettled(pending);
    await source.return?.();
  }
}
