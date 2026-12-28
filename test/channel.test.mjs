import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { channel, tuple } from 'nextflow-typescript';

test('maps, filters and flattens async data, dropping null map results', async () => {
  const values = channel.from(async function* () {
    yield* [1, 2, 3, 4];
  });
  assert.deepEqual(
    await values
      .map(async (n) => (n === 1 ? null : n * 2))
      .filter((n) => n > 4)
      .flatMap((n) => [n, n + 1])
      .toArray(),
    [6, 7, 8, 9],
  );
  assert.deepEqual(
    await channel
      .of([1, [2, [3]]], 4)
      .flatten()
      .toArray(),
    [1, 2, 3, 4],
  );
  assert.deepEqual(await values.map((n) => (n === 1 ? 0 : n === 2 ? false : undefined)).toArray(), [
    0,
    false,
  ]);
});

test('a shared producer runs once across branches and closes after the last reader', async () => {
  let opened = 0,
    closed = 0,
    seen = 0;
  const source = channel
    .from(function* () {
      opened++;
      try {
        for (let i = 0; i < 20; i++) yield i;
      } finally {
        closed++;
      }
    })
    .view(() => seen++);
  const items = channel.zip(
    source.take(3),
    source.map((n) => n + 1),
  );
  assert.equal(opened, 0);
  assert.deepEqual(await items.toArray(), [
    [0, 1],
    [1, 2],
    [2, 3],
  ]);
  assert.equal(opened, 1);
  assert.equal(closed, 1);
  assert.ok(seen <= 4);
  assert.deepEqual(await source.take(0).toArray(), []);
  assert.equal(opened, 1);
  assert.deepEqual(await source.first().toArray(), [0]);
  assert.equal(closed, 2);
});

test('zip reuses plain and value inputs and stops with the shortest queue', async () => {
  assert.deepEqual(await channel.zip(channel.value('v'), channel.of(1, 2), true).toArray(), [
    ['v', 1, true],
    ['v', 2, true],
  ]);
  assert.deepEqual(await channel.zip(channel.of('v'), channel.of(1, 2)).toArray(), [['v', 1]]);
  assert.deepEqual(await channel.zip(channel.empty(), 3).toArray(), []);
  assert.deepEqual(
    await channel
      .zip(
        channel.value(1).map((n) => n + 1),
        3,
      )
      .toArray(),
    [[2, 3]],
  );
  assert.equal(channel.zip(1, 2).kind, 'value');
  assert.equal(channel.zip(1, channel.of(1)).kind, 'queue');
});

test('zip propagates simultaneous input failures when another input ends', async () => {
  for (const failure of [new Error('bad item'), new DOMException('source aborted', 'AbortError')]) {
    const bad = channel.of(1).map(() => {
      throw failure;
    });
    const empty = channel.empty();
    for (const inputs of [
      [empty, bad],
      [bad, empty],
      [empty.map(String), bad],
    ]) {
      await assert.rejects(channel.zip(...inputs).toArray(), (error) => error === failure);
    }
  }
});

test('shortest zip and early mix release pending producers through transformations', async (t) => {
  for (const [name, read, expected] of [
    ['zip', (slow) => channel.zip(channel.of(1), slow), [[1, 10]]],
    [
      'mix',
      (slow) =>
        channel
          .of(1)
          .mix(slow.filter(() => false))
          .take(1),
      [1],
    ],
  ]) {
    await t.test(name, { timeout: 2000 }, async () => {
      let closed = false;
      const slow = channel.from(async function* (signal) {
        try {
          yield 10;
          await delay(10000, undefined, { signal, ref: false });
          yield 20;
        } finally {
          closed = signal.aborted;
        }
      });
      assert.deepEqual(await read(slow.map((n) => n)).toArray(), expected);
      assert.ok(closed);
    });
  }
});

test(
  'a finished reader leaves its shared producer available to other branches',
  { timeout: 2000 },
  async () => {
    const gate = Promise.withResolvers();
    let opened = 0;
    const shared = channel.from(async function* (signal) {
      opened++;
      await gate.promise;
      signal.throwIfAborted();
      yield 4;
      yield 5;
    });
    const short = channel
      .zip(
        shared.map((n) => n),
        channel.empty(),
      )
      .ifEmpty(() => {
        gate.resolve();
        return 0;
      });
    assert.deepEqual(await short.concat(shared).toArray(), [0, 4, 5]);
    assert.equal(opened, 1);
  },
);

test('mix and join retain the first error while closing blocked siblings', async (t) => {
  for (const [name, read, expected] of [
    [
      'mix',
      (slow) =>
        channel
          .of(1)
          .map(() => {
            throw Error('bad item');
          })
          .mix(slow),
      /bad item/,
    ],
    ['join', (slow) => channel.of(1).join(slow), /Expected a tuple/],
  ]) {
    await t.test(name, { timeout: 2000 }, async () => {
      let closed = false;
      const slow = channel.from(async function* (signal) {
        try {
          await delay(10000, undefined, { signal, ref: false });
          yield [1];
        } finally {
          closed = true;
        }
      });
      await assert.rejects(read(slow).toArray(), expected);
      assert.ok(closed);
    });
  }
});

test('releasing an unfinished input skips empty-channel callbacks', { timeout: 2000 }, async () => {
  let called = false;
  const slow = channel.from(async function* (signal) {
    await delay(10000, undefined, { signal, ref: false });
    yield 1;
  });
  const fallback = slow.ifEmpty(() => {
    called = true;
    return 0;
  });
  assert.deepEqual(await channel.zip(channel.empty(), fallback).toArray(), []);
  assert.equal(called, false);
});

test('aggregates preserve the distinction between empty lists and absent values', async () => {
  const empty = channel.empty();
  assert.deepEqual(await empty.toList().toArray(), [[]]);
  assert.deepEqual(await empty.collect().toArray(), []);
  assert.deepEqual(await empty.count().toArray(), [0]);
  assert.deepEqual(
    await empty
      .last()
      .ifEmpty(() => 42)
      .toArray(),
    [42],
  );
  assert.deepEqual(await empty.first().toArray(), []);
  const values = channel.of([1, 2], [3, 4]);
  assert.deepEqual(await values.collect().toArray(), [[1, 2, 3, 4]]);
  assert.deepEqual(await values.collect({ flat: false }).toArray(), [
    [
      [1, 2],
      [3, 4],
    ],
  ]);
  assert.deepEqual(await channel.of(10, 2, 5).toSortedList().toArray(), [[2, 5, 10]]);
  assert.deepEqual(await channel.of(1, 2, 3).sum().toArray(), [6]);
  assert.deepEqual(
    await channel
      .of(1, 2, 3)
      .reduce(2, async (a, n) => a * n)
      .toArray(),
    [12],
  );
});

test('distinct compares adjacent items while unique tracks all keys', async () => {
  const source = channel.of([1], [1], [2], [1], [3]);
  assert.deepEqual(await source.distinct().toArray(), [[1], [2], [1], [3]]);
  assert.deepEqual(await source.unique().toArray(), [[1], [2], [3]]);
  assert.deepEqual(
    await channel
      .of('AA', 'aa', 'Aa', 'B')
      .unique((s) => s.toLowerCase())
      .toArray(),
    ['AA', 'B'],
  );
});

test('groups multiple columns and emits complete batches before upstream closes', async () => {
  const input = channel.of(
    tuple('a', 1, 'x'),
    tuple('b', 2, 'y'),
    tuple('a', 3, 'x'),
    tuple('a', 4, 'z'),
  );
  assert.deepEqual(await input.groupTuple().toArray(), [
    ['a', [1, 3, 4], ['x', 'x', 'z']],
    ['b', [2], ['y']],
  ]);
  assert.deepEqual(await input.groupTuple({ by: [0, 2], size: 2 }).toArray(), [['a', [1, 3], 'x']]);
  assert.deepEqual(await input.groupTuple({ size: 2, remainder: true }).toArray(), [
    ['a', [1, 3], ['x', 'x']],
    ['b', [2], ['y']],
    ['a', [4], ['z']],
  ]);
  const limited = channel.from(function* () {
    yield [1, 2];
    yield [1, 3];
    throw Error('read too far');
  });
  assert.deepEqual(await limited.groupTuple({ size: 2 }).first().toArray(), [[1, [2, 3]]]);
});

test('joins support composite keys, unmatched rows and duplicate validation', async () => {
  const left = channel.of([1, 'one', 'a'], [2, 'two', 'b']);
  const right = channel.of([2, 20, 'b'], [3, 30, 'c']);
  assert.deepEqual(await left.join(right, { by: [0, 2], remainder: true }).toArray(), [
    [2, 'b', 'two', 20],
    [1, 'a', 'one', null],
    [3, 'c', null, 30],
  ]);
  await assert.rejects(left.join(right, { failOnMismatch: true }).toArray(), /Unmatched/);
  await assert.rejects(
    channel
      .of([1, 1], [1, 2])
      .join(channel.of([1, 'a']), { failOnDuplicate: true })
      .toArray(),
    /Duplicate/,
  );
  await assert.rejects(
    left.join(right, { remainder: true, failOnMismatch: true }).toArray(),
    /Choose/,
  );
});

test('padded joins keep a stable width for each input', async () => {
  const fixed = channel.of(['x', 9]);
  const rows = [
    ['a', 1],
    ['b', 2, 3],
  ];
  for (const order of [rows, rows.toReversed()]) {
    const uneven = channel.fromList(order);
    for (const [left, right] of [
      [fixed, uneven],
      [uneven, fixed],
    ]) {
      await assert.rejects(
        left.join(right, { remainder: true }).toArray(),
        /same number of columns/,
      );
      assert.deepEqual(await left.join(right).toArray(), []);
    }
  }
  const left = channel.of(['a', 1, 'east', 2]);
  const right = channel.of(['b', 3, 'west']);
  assert.deepEqual(await left.join(right, { by: [0, 2], remainder: true }).toArray(), [
    ['a', 'east', 1, 2, null],
    ['b', 'west', null, null, 3],
  ]);
  assert.deepEqual(await left.join(channel.empty(), { remainder: true }).toArray(), [
    ['a', 1, 'east', 2, null],
  ]);
});

test('combine forms all products including repeated keys', async () => {
  const left = channel.of(['a', 1], ['a', 2], ['b', 3]);
  const right = channel.of(['a', 10], ['a', 20]);
  assert.deepEqual((await left.combine(right, { by: 0 }).toArray()).sort(), [
    ['a', 1, 10],
    ['a', 1, 20],
    ['a', 2, 10],
    ['a', 2, 20],
  ]);
  assert.deepEqual((await channel.of('a', 'b').combine(channel.of(1, 2)).toArray()).sort(), [
    ['a', 1],
    ['a', 2],
    ['b', 1],
    ['b', 2],
  ]);
});

test('branch preserves null and undefined inputs selected by a predicate', async () => {
  const { empty, other } = channel.of(null, 0, undefined, false).branch({
    empty: (item) => item == null,
    other: () => true,
  });
  assert.deepEqual(await empty.concat(other).toArray(), [null, undefined, 0, false]);
  const { all } = channel.value(null).branch({ all: () => true });
  assert.equal(all.kind, 'value');
  assert.deepEqual(await all.toArray(), [null]);
});

test('branch routes to the first match, mix consumes ready items and concat preserves source order', async () => {
  const source = channel.of(1, 2, 3, 4, 5);
  const { even, large } = source.branch({ even: (n) => n % 2 === 0, large: (n) => n >= 3 });
  assert.deepEqual(await even.concat(large).toArray(), [2, 4, 3, 5]);
  const later = channel.from(async function* () {
    await delay(20);
    yield 2;
  });
  assert.deepEqual(await later.mix(channel.of(1)).toArray(), [1, 2]);
  assert.deepEqual(await source.collate(2).toArray(), [[1, 2], [3, 4], [5]]);
  assert.deepEqual(await source.collate(2, false).toArray(), [
    [1, 2],
    [3, 4],
  ]);
});

test('invalid sizes, tuple shapes and key indices fail clearly', async () => {
  assert.throws(() => channel.of(1).take(-1), /take/);
  assert.throws(() => channel.of(1).collate(0), /size/);
  await assert.rejects(
    channel
      .of([1])
      .groupTuple({ by: [0, 0] })
      .toArray(),
    /indices/,
  );
  await assert.rejects(channel.of([1]).groupTuple({ by: 2 }).toArray(), /tuple/);
  await assert.rejects(channel.of([1], [1, 2]).groupTuple().toArray(), /same number/);
});

test('tuple keys compare nested records independently of property insertion order', async () => {
  const a = { id: 2, part: { date: 'today', region: 'west' } };
  const b = { part: { region: 'west', date: 'today' }, id: 2 };
  const rows = channel.of([a, 'alpha'], [b, 'beta']);
  assert.deepEqual(await rows.groupTuple().toArray(), [[a, ['alpha', 'beta']]]);
  assert.deepEqual(await channel.of(a, b).unique().toArray(), [a]);
  assert.deepEqual(
    await channel
      .of([a, 2])
      .join(channel.of([b, 3]))
      .toArray(),
    [[a, 2, 3]],
  );
});
