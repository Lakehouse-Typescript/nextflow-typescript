import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  channel,
  history,
  mermaid,
  TaskError,
  trace,
  workflow,
  WorkflowError,
} from 'nextflow-typescript';
import { workspace } from './helpers.mjs';

test('plan shows dependencies without reading channels or executing process bodies', async (t) => {
  const workDir = await workspace(t);
  let calls = 0;
  const flow = workflow('orders', { factor: 2 }, ({ process, params }) => {
    const inputs = channel.from(() => {
      calls++;
      return [2, 3, 4];
    });
    const factor = process('FACTOR', params.factor, { run: ({ input }) => input });
    const totals = process('TOTAL', channel.zip(inputs, factor), {
      fair: true,
      run: ({ input: [a, b] }) => {
        calls++;
        return a * b;
      },
    });
    return { totals, sum: totals.sum(), first: totals.first() };
  });
  const plan = flow.plan();
  assert.deepEqual(
    plan.processes.map((node) => node.needs),
    [[], ['FACTOR']],
  );
  assert.deepEqual(plan.outputs, { totals: ['TOTAL'], sum: ['TOTAL'], first: ['TOTAL'] });
  assert.match(mermaid(plan), /p0 --> p1/);
  assert.equal(calls, 0);
  const result = await flow.run({ params: { factor: 3 }, workDir, concurrency: 1 });
  assert.deepEqual(result.outputs, { totals: [6, 9, 12], sum: [27], first: [6] });
  assert.equal(calls, 4);
  assert.equal(result.tasks.length, 4);
  assert.equal(result.status, 'SUCCESS');
});

test('runs unreturned processes and preserves empty inputs and filtered outputs', async (t) => {
  const workDir = await workspace(t);
  let calls = 0;
  const flow = workflow('sink', ({ process }) => {
    process('NO_INPUTS', channel.empty(), { run: () => assert.fail() });
    process('PICK', channel.of(1, 2, 3), {
      when: (n) => n !== 2,
      tag: (n) => 'tag-' + n,
      run: () => {
        calls++;
      },
    });
  });
  const result = await flow.run({ workDir });
  assert.deepEqual(result.outputs, {});
  assert.equal(calls, 2);
  assert.equal(result.tasks.length, 3);
  assert.equal(result.tasks.find((task) => task.tag === 'tag-2').status, 'SKIPPED');
});

test('execution overlaps stages before the entire source closes', { timeout: 3000 }, async (t) => {
  const workDir = await workspace(t);
  const ready = Promise.withResolvers();
  const flow = workflow('stream', ({ process }) => {
    const source = channel.from(async function* () {
      yield 1;
      await ready.promise;
      yield 2;
    });
    const a = process('A', source, { run: ({ input }) => input + 1 });
    return process('B', a, {
      fair: true,
      run: ({ input }) => {
        ready.resolve();
        return input + 1;
      },
    });
  });
  assert.deepEqual((await flow.run({ workDir, concurrency: 2 })).outputs, [3, 4]);
});

test('maxForks bounds parallel work and fair keeps input order', { timeout: 3000 }, async (t) => {
  const workDir = await workspace(t);
  let active = 0,
    max = 0;
  const release = Promise.withResolvers();
  const started = Promise.withResolvers();
  const completed = [];
  const flow = workflow('fair', ({ process }) =>
    process('PROCESS', channel.of(1, 2, 3, 4), {
      maxForks: 2,
      fair: true,
      async run({ input }) {
        max = Math.max(max, ++active);
        if (input === 1) {
          started.resolve();
          await release.promise;
        }
        if (input === 2) {
          await started.promise;
          release.resolve();
        }
        completed.push(input);
        --active;
        return input;
      },
    }),
  );
  assert.deepEqual((await flow.run({ workDir, concurrency: 4, cpus: 4 })).outputs, [1, 2, 3, 4]);
  assert.equal(max, 2);
  assert.equal(completed[0], 2);
});

test(
  'CPU budget and task count apply across concurrent processes',
  { timeout: 3000 },
  async (t) => {
    const workDir = await workspace(t);
    const overlap = Promise.withResolvers();
    let cpu = 0,
      maxCpu = 0,
      active = 0,
      maxActive = 0;
    async function run({ cpus, input }) {
      cpu += cpus;
      maxCpu = Math.max(maxCpu, cpu);
      maxActive = Math.max(maxActive, ++active);
      if (active === 2) overlap.resolve();
      await overlap.promise;
      cpu -= cpus;
      active--;
      return input;
    }
    const flow = workflow('limits', ({ process }) => {
      const nodes = channel.of(1, 2, 3, 4);
      return {
        big: process('BIG', nodes, { run, cpus: 2, maxForks: 1 }),
        small: process('SMALL', nodes, { run, cpus: 1 }),
      };
    });
    const result = await flow.run({ workDir, cpus: 3, concurrency: 2 });
    assert.equal(result.tasks.length, 8);
    assert.ok(maxCpu <= 3);
    assert.equal(maxActive, 2);
    await assert.rejects(flow.run({ workDir, cpus: 1 }), /more CPUs/);
  },
);

test('retry attempts have distinct directories and a successful attempt is reusable', async (t) => {
  const workDir = await workspace(t);
  const traceFile = join(workDir, 'report.tsv');
  const flow = workflow('retry', ({ process }) =>
    process('TRY', 5, {
      errorStrategy: 'retry',
      run: ({ attempt, input }) => {
        if (attempt === 1) throw Error('transient\nerror');
        return input * 2;
      },
    }),
  );
  const result = await flow.run({ workDir, traceFile });
  assert.deepEqual(result.outputs, [10]);
  assert.deepEqual(
    result.tasks.map((t) => t.status),
    ['RETRY', 'COMPLETED'],
  );
  assert.equal(result.tasks[1].attempt, 2);
  assert.notEqual(result.tasks[0].workDir, result.tasks[1].workDir);
  assert.equal(await readFile(traceFile, 'utf8'), trace(result));
  assert.equal(trace(result).trim().split('\n').length, 3);
  const resumed = await flow.run({ workDir, resume: true });
  assert.equal(resumed.tasks[0].status, 'CACHED');
  assert.deepEqual(resumed.outputs, [10]);
  assert.equal((await history(workDir)).length, 2);
});

test('ignore preserves successful siblings, terminal failures retain diagnostics', async (t) => {
  const workDir = await workspace(t);
  const failing = (strategy) =>
    workflow('error', ({ process }) =>
      process('CHECK', channel.of(1, 2, 3), {
        fair: true,
        errorStrategy: strategy,
        maxRetries: 2,
        run: ({ input }) => {
          if (input === 2) throw Error('bad row');
          return input;
        },
      }),
    );
  const first = await failing('ignore').run({ workDir });
  assert.deepEqual(first.outputs, [1, 3]);
  assert.equal(first.tasks.find((task) => task.index === 2).status, 'IGNORED');
  await assert.rejects(failing('retry').run({ workDir, concurrency: 1 }), (error) => {
    assert.ok(error instanceof WorkflowError);
    assert.ok(error.cause instanceof TaskError);
    assert.match(error.message, /CHECK \(2\).*attempt 3: bad row/);
    assert.deepEqual(
      error.report.tasks.map((task) => task.status),
      ['COMPLETED', 'RETRY', 'RETRY', 'FAILED'],
    );
    return true;
  });
  assert.ok(
    (await history(workDir)).some(
      (run) => run.status === 'FAILED' && run.error.includes('bad row'),
    ),
  );
});

test('stubs use their own cache and the normal implementation can resume separately', async (t) => {
  const workDir = await workspace(t);
  const flow = workflow('stub', ({ process }) =>
    process('STEP', 1, { run: () => 42, stub: () => 0 }),
  );
  assert.deepEqual((await flow.run({ workDir })).outputs, [42]);
  const stub = await flow.run({ workDir, resume: true, stubRun: true });
  assert.deepEqual(stub.outputs, [0]);
  assert.equal(stub.tasks[0].status, 'COMPLETED');
  const next = await flow.run({ workDir, resume: true });
  assert.deepEqual(next.outputs, [42]);
  assert.equal(next.tasks[0].status, 'CACHED');
});

test('abort propagates to active callbacks, releases resources and persists cancellation', async (t) => {
  const workDir = await workspace(t);
  const controller = new AbortController();
  const started = Promise.withResolvers();
  let stopped = false;
  const flow = workflow('cancel', ({ process }) =>
    process('SLEEP', channel.of(1, 2, 3), {
      async run({ signal }) {
        started.resolve();
        try {
          await delay(5000, undefined, { signal });
        } finally {
          stopped = true;
        }
      },
    }),
  );
  const running = flow.run({ workDir, signal: controller.signal, concurrency: 1 });
  await started.promise;
  controller.abort(Error('cancelled by caller'));
  await assert.rejects(running, /cancelled by caller/);
  assert.ok(stopped);
  const [report] = await history(workDir);
  assert.equal(report.status, 'CANCELLED');
  assert.deepEqual(
    report.tasks.map((t) => t.status),
    ['CANCELLED'],
  );
});

test('workflow construction catches invalid names, duplicate processes and incompatible options', () => {
  assert.throws(() => workflow('../bad', () => {}), /name/);
  assert.throws(
    () =>
      workflow('dup', ({ process }) => {
        for (let i = 0; i < 2; i++) process('A', 0, { run: () => 1 });
      }).plan(),
    /Duplicate/,
  );
  for (const [options, expected] of [
    [{}, /one of/],
    [{ script: 'echo 1', run: () => 1 }, /one of/],
    [{ run: () => 1, maxForks: 0 }, /maxForks/],
    [{ run: () => 1, maxRetries: -1 }, /maxRetries/],
    [{ script: 'true', timeoutMs: 0 }, /timeoutMs/],
  ]) {
    assert.throws(
      () => workflow('bad', ({ process }) => process('BAD', 1, options)).plan(),
      expected,
    );
  }
  assert.throws(() => workflow('shape', () => ({ invalid: 42 })).plan(), /channel/);
});

test('nested scopes reuse the same process with independent cache keys and named outputs', async (t) => {
  const workDir = await workspace(t);
  function twice({ process }) {
    return process('ADD', channel.of(2), { run: ({ input }) => input + input });
  }
  const flow = workflow('modules', ({ scope }) => {
    const a = scope('left', twice);
    const b = scope('right', ({ scope }) => scope('inner', twice));
    return { a, b };
  });
  assert.deepEqual(flow.plan().outputs, { a: ['left.ADD'], b: ['right.inner.ADD'] });
  const result = await flow.run({ workDir });
  assert.deepEqual(result.outputs, { a: [4], b: [4] });
  assert.notEqual(result.tasks[0].hash, result.tasks[1].hash);
});

test(
  'producer errors abort sibling work and cooperative async sources',
  { timeout: 3000 },
  async (t) => {
    const workDir = await workspace(t);
    const started = Promise.withResolvers();
    let closed = false;
    const flow = workflow('failfast', ({ process }) => {
      const bad = channel.from(async function* () {
        yield 1;
        await started.promise;
        throw Error('upstream closed');
      });
      const waiting = channel.from(async function* (signal) {
        try {
          yield 1;
          await delay(10000, undefined, { signal });
        } finally {
          closed = true;
        }
      });
      const slow = async ({ signal }) => {
        started.resolve();
        await delay(10000, undefined, { signal });
      };
      return { a: process('A', bad, { run: slow }), b: process('B', waiting, { run: slow }) };
    });
    await assert.rejects(flow.run({ workDir, concurrency: 3, cpus: 3 }), /upstream closed/);
    assert.ok(closed);
  },
);

test('a failed run resumes successful predecessors and re-executes the failed item', async (t) => {
  const workDir = await workspace(t);
  const calls = [];
  let repaired = false;
  const flow = workflow('recover', ({ process }) =>
    process('STEP', channel.of(1, 2, 3), {
      run: ({ input }) => {
        calls.push(input);
        if (input === 2 && !repaired) throw Error('temporary failure');
        return input;
      },
    }),
  );
  await assert.rejects(flow.run({ workDir, concurrency: 1 }), /temporary failure/);
  repaired = true;
  const result = await flow.run({ workDir, concurrency: 1, resume: true });
  assert.deepEqual(result.outputs, [1, 2, 3]);
  assert.deepEqual(
    result.tasks.map((t) => t.status),
    ['CACHED', 'COMPLETED', 'COMPLETED'],
  );
  assert.deepEqual(calls, [1, 2, 2, 3]);
});

test('ordered batching preserves task identities after a concurrent resume', async (t) => {
  const workDir = await workspace(t);
  const flow = workflow('batch', ({ process }) => {
    const rows = channel.fromList(Array.from({ length: 40 }, (_, i) => i));
    const squares = process('SQUARE', rows, { fair: true, run: ({ input }) => input * input });
    return process('SUM', squares.collate(5), {
      run: ({ input }) => input.reduce((a, b) => a + b, 0),
    }).sum();
  });
  const first = await flow.run({ workDir, concurrency: 8 });
  const second = await flow.run({ workDir, concurrency: 4, resume: true });
  assert.deepEqual(first.outputs, [20540]);
  assert.deepEqual(first.outputs, second.outputs);
  assert.equal(second.tasks.length, 48);
  assert.ok(second.tasks.every((task) => task.status === 'CACHED'));
});
