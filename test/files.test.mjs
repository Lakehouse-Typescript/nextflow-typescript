import assert from 'node:assert/strict';
import { mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { channel, CommandError, file, FileRef, quote, shell, workflow } from 'nextflow-typescript';
import { workspace } from './helpers.mjs';

test('glob factories sort, deduplicate and pair files', async (t) => {
  const cwd = await workspace(t);
  for (const name of ['b_2.txt', 'b_1.txt', 'a_2.txt', 'a_1.txt', 'c_1.txt'])
    await writeFile(join(cwd, name), name);
  await mkdir(join(cwd, 'd.txt'));
  const matches = await channel
    .fromPath(['*.txt', 'b*'], { cwd })
    .map((f) => f.name)
    .toArray();
  assert.deepEqual(matches, ['a_1.txt', 'a_2.txt', 'b_1.txt', 'b_2.txt', 'c_1.txt']);
  const pairs = await channel
    .fromFilePairs('*_{1,2}.txt', { cwd })
    .map(([key, files]) => [key, files.map((f) => f.name)])
    .toArray();
  assert.deepEqual(pairs, [
    ['a', ['a_1.txt', 'a_2.txt']],
    ['b', ['b_1.txt', 'b_2.txt']],
  ]);
  assert.deepEqual(await channel.fromPath('missing*', { cwd }).toArray(), []);
  await assert.rejects(
    channel.fromPath('missing*', { cwd, checkIfExists: true }).toArray(),
    /No files/,
  );
});

test('stages nested file references and feeds validated outputs to downstream tasks', async (t) => {
  const workDir = await workspace(t);
  const original = file(join(workDir, "a file's name.txt"));
  await writeFile(original.path, 'green');
  const target = join(workDir, 'published');
  const flow = workflow('files', ({ process }) => {
    const files = process(
      'MAKE',
      { source: [original] },
      {
        publishDir: target,
        script: ({
          input: {
            source: [input],
          },
        }) => shell`mkdir pages
        tr a-z A-Z < ${input} > pages/one.txt
        echo blue > pages/two.txt
        echo changed > ${input}`,
        output: async ({ outputs }) => outputs('**/*.txt'),
      },
    );
    return process('READ', files, {
      run: async ({ input, workDir }) => {
        for (const ref of input) {
          assert.ok(ref instanceof FileRef);
          assert.equal(ref.path, join(workDir, ref.name));
        }
        return Promise.all(input.map((f) => f.text()));
      },
    });
  });
  const { outputs, tasks } = await flow.run({ workDir });
  assert.deepEqual(outputs, [['GREEN', 'blue\n']]);
  assert.equal(await original.text(), 'green');
  assert.equal(await readFile(join(target, 'pages', 'one.txt'), 'utf8'), 'GREEN');
  assert.notEqual(tasks[0].workDir, tasks[1].workDir);
  await rm(target, { recursive: true });
  const resumed = await flow.run({ workDir, resume: true });
  assert.deepEqual(
    resumed.tasks.map((task) => task.status),
    ['CACHED', 'CACHED'],
  );
  assert.equal(await readFile(join(target, 'pages', 'two.txt'), 'utf8'), 'blue\n');
});

test('changed inputs, modified outputs and missing output files invalidate cached tasks', async (t) => {
  const workDir = await workspace(t);
  const input = file(join(workDir, 'input.txt'));
  await writeFile(input.path, 'abc');
  let calls = 0;
  const flow = workflow('invalidate', ({ process }) =>
    process('COPY', input, {
      async run({ input, output }) {
        calls++;
        const path = output('out.txt');
        await writeFile(path.path, await input.text());
        return path;
      },
    }),
  );
  const run = async (status) => {
    const {
      tasks,
      outputs: [ref],
    } = await flow.run({ workDir, resume: true });
    assert.equal(tasks[0].status, status);
    assert.ok(ref instanceof FileRef);
    assert.equal(await ref.text(), await input.text());
    return ref;
  };
  await run('COMPLETED');
  await run('CACHED');
  await writeFile(input.path, 'xyz');
  const changed = await run('COMPLETED');
  await writeFile(changed.path, 'bad');
  const repaired = await run('COMPLETED');
  await rm(repaired.path);
  await run('COMPLETED');
  assert.equal(calls, 4);
});

test('value cache preserves data types and invalidates with params, version or task definition', async (t) => {
  const workDir = await workspace(t);
  const when = new Date('2026-04-01');
  const run = ({ input }) => input;
  const input = {
    msg: 'ß',
    big: 7n,
    arr: [-0, undefined, null, false, when],
    file: 'plain string',
  };
  function flow(cacheKey, body = run, cache = true) {
    return workflow('values', { multiplier: 1 }, ({ process }) =>
      process('VALUE', input, { cache, cacheKey, run: body }),
    );
  }
  const options = { workDir, resume: true };
  assert.deepEqual((await flow(1).run(options)).outputs, [input]);
  const cached = await flow(1).run(options);
  assert.equal(cached.tasks[0].status, 'CACHED');
  assert.deepEqual(cached.outputs, [input]);
  for (const result of [
    await flow(1).run({ ...options, params: { multiplier: 2 } }),
    await flow(2).run(options),
    await flow(1, ({ input }) => ({ ...input })).run(options),
    await flow(1, run, false).run(options),
    await flow(1).run({ workDir }),
  ])
    assert.equal(result.tasks[0].status, 'COMPLETED');
});

test('corrupt manifests are cache misses and repeated inputs keep separate task directories', async (t) => {
  const workDir = await workspace(t);
  const flow = workflow('duplicate', ({ process }) =>
    process('SAME', channel.of(3, 3), { run: ({ input }) => input }),
  );
  const options = { workDir, resume: true };
  const first = await flow.run(options);
  assert.notEqual(first.tasks[0].hash, first.tasks[1].hash);
  assert.notEqual(first.tasks[0].workDir, first.tasks[1].workDir);
  await writeFile(join(workDir, '.nextflow-ts', 'cache', first.tasks[0].hash + '.json'), '{bad');
  const second = await flow.run(options);
  assert.deepEqual(second.tasks.map((task) => task.status).sort(), ['CACHED', 'COMPLETED']);
});

test('rejects staging collisions, missing required files and outputs outside the task', async (t) => {
  const workDir = await workspace(t);
  const input = file(join(workDir, 'x.txt'));
  await writeFile(input.path, 'x');
  await mkdir(join(workDir, 'sub'));
  const other = file(join(workDir, 'sub', 'x.txt'));
  await writeFile(other.path, 'y');
  const failure = (data, run, pattern) =>
    assert.rejects(
      workflow('invalid', ({ process }) => process('BAD', data, { run })).run({ workDir }),
      pattern,
    );
  await failure([input, other], () => 1, /share a staging name/);
  await failure(1, ({ output }) => output('../outside.txt'), /relative file/);
  await failure(1, ({ output }) => output('missing.txt'), /ENOENT/);
  await failure(1, ({ outputs }) => outputs('*.missing'), /Missing output/);
  await failure(
    1,
    async ({ output }) => {
      const ref = output('bad');
      await symlink(input.path, ref.path);
      return ref;
    },
    /task directory/,
  );
  const empty = workflow('empty', ({ process }) =>
    process('OPTIONAL', 1, { run: ({ outputs }) => outputs('*.missing', { optional: true }) }),
  );
  assert.deepEqual((await empty.run({ workDir })).outputs, [[]]);
});

test('two distinct tasks cannot silently publish to the same path', async (t) => {
  const workDir = await workspace(t);
  const flow = workflow('collision', ({ process }) =>
    process('WRITE', channel.of(1, 2), {
      script: 'echo text > same',
      output: ({ output }) => output('same'),
      publishDir: join(workDir, 'published'),
    }),
  );
  await assert.rejects(flow.run({ workDir }), /same output/);
});

test('shell quotes values and word lists, passes stdin and env and records command logs', async (t) => {
  const workDir = await workspace(t);
  const raw = "it's $HOME; literal text";
  assert.throws(() => quote('bad\0value'), /NUL/);
  const flow = workflow('shell', ({ process }) =>
    process('ECHO', raw, {
      env: { LABEL: 'hello' },
      stdin: 'from stdin\n',
      script: ({ input }) => shell`printf '%s\n' ${[input, 'two words']}
      cat
      echo "$LABEL" >&2`,
      output: ({ stdout, stderr, exitCode }) => ({ stdout, stderr, exitCode }),
    }),
  );
  const result = await flow.run({ workDir });
  const dir = result.tasks[0].workDir;
  const stdout = raw + '\ntwo words\nfrom stdin\n';
  assert.deepEqual(result.outputs, [{ stdout, stderr: 'hello\n', exitCode: 0 }]);
  assert.equal(await readFile(join(dir, '.command.out'), 'utf8'), stdout);
  assert.equal(await readFile(join(dir, '.command.err'), 'utf8'), 'hello\n');
  assert.equal(await readFile(join(dir, '.exitcode'), 'utf8'), '0\n');
  assert.match(await readFile(join(dir, '.command.sh'), 'utf8'), /printf/);
});

test('Bash pipe failures keep the exit status and stderr and stop dependent tasks', async (t) => {
  const workDir = await workspace(t);
  const flow = workflow('failed', ({ process }) => {
    const bad = process('BAD', true, { script: 'echo diagnostic >&2; (exit 17) | cat' });
    return process('UNREACHED', bad, { run: () => assert.fail() });
  });
  await assert.rejects(flow.run({ workDir }), (error) => {
    assert.equal(error.report.tasks.length, 1);
    assert.equal(error.report.tasks[0].exitCode, 17);
    assert.ok(error.cause.cause instanceof CommandError);
    assert.match(error.message, /diagnostic/);
    return true;
  });
});

test('timeouts terminate a running Bash process group', { timeout: 3000 }, async (t) => {
  const workDir = await workspace(t);
  const flow = workflow('timeout', ({ process }) =>
    process('WAIT', true, { script: 'sleep 10 & wait', timeoutMs: 80 }),
  );
  await assert.rejects(flow.run({ workDir }), /timeout|timed out/i);
});

test('file pair keys come from the wildcard even with several suffix components', async (t) => {
  const cwd = await workspace(t);
  for (const name of ['sale.v2_R1_001.csv', 'sale.v2_R2_001.csv', 'partial_R1_001.csv'])
    await writeFile(join(cwd, name), '');
  const paired = channel.fromFilePairs('*_R{1,2}_001.csv', { cwd, size: -1 });
  assert.deepEqual(await paired.map(([key, files]) => [key, files.length]).toArray(), [
    ['partial', 1],
    ['sale.v2', 2],
  ]);
  assert.throws(() => channel.fromFilePairs('literal'), /filename pattern/);
});

test('splitText streams text and files in newline-terminated chunks per input', async (t) => {
  const dir = await workspace(t);
  const source = file(join(dir, 'data.txt'));
  await writeFile(source.path, 'one\r\ntwo\nthree');
  assert.deepEqual(await channel.of(source, 'four\n\nfive\n', '').splitText({ by: 2 }).toArray(), [
    'one\ntwo\n',
    'three\n',
    'four\n\n',
    'five\n',
  ]);
  assert.deepEqual(await channel.of(source).splitText().first().toArray(), ['one\n']);
  await assert.rejects(
    channel
      .of(file(join(dir, 'missing')))
      .splitText()
      .toArray(),
    /ENOENT/,
  );
});

test('resume checks rendered Bash commands and stdin including closed-over values', async (t) => {
  const workDir = await workspace(t);
  let label = 'first',
    stdin = 'cat';
  const flow = workflow('template', ({ process }) =>
    process('PRINT', true, {
      script: () => shell`echo ${label}
      cat`,
      stdin: () => stdin,
    }),
  );
  const run = () => flow.run({ workDir, resume: true });
  assert.deepEqual((await run()).outputs, ['first\ncat']);
  assert.equal((await run()).tasks[0].status, 'CACHED');
  label = 'second';
  assert.deepEqual((await run()).outputs, ['second\ncat']);
  stdin = 'dog';
  assert.deepEqual((await run()).outputs, ['second\ndog']);
  assert.equal((await run()).tasks[0].status, 'CACHED');
});
