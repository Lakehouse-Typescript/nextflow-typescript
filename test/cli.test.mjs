import assert from 'node:assert/strict';
import test from 'node:test';
import { spawnSync } from 'node:child_process';
import { readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { workspace } from './helpers.mjs';

function invoke(cwd, ...args) {
  return spawnSync(process.execPath, [resolve('dist/cli.js'), ...args], {
    encoding: 'utf8',
    cwd,
    timeout: 10000,
  });
}

function run(cwd, ...args) {
  const result = invoke(cwd, ...args);
  assert.equal(result.status, 0, result.stderr);
  return result.stdout;
}

const words = resolve('examples/words.mjs');
const orders = resolve('examples/orders.mts');

test('CLI runs a file pipeline, resumes from another process, lists history and emits TSV', async (t) => {
  const cwd = await workspace(t);
  const args = ['run', words, '-work-dir', 'custom', '--json', '-with-trace', 'tasks.tsv'];
  const first = JSON.parse(run(cwd, ...args));
  assert.equal(first.outputs.report[0].total, 13);
  assert.equal(first.tasks.length, 3);
  assert.equal(JSON.parse(await readFile(join(cwd, 'results', 'words.json'), 'utf8')).total, 13);
  const second = JSON.parse(run(cwd, ...args, '-resume'));
  assert.deepEqual(first.outputs, second.outputs);
  assert.ok(second.tasks.every((task) => task.status === 'CACHED'));
  const logs = JSON.parse(run(cwd, 'log', '--work-dir', 'custom', '--json'));
  assert.equal(logs.length, 2);
  assert.equal(logs[0].id, second.id);
  assert.equal(
    run(cwd, 'log', second.id, '-w', 'custom'),
    await readFile(join(cwd, 'tasks.tsv'), 'utf8'),
  );
  assert.match(run(cwd, 'log', '-w', 'custom'), /words\s+SUCCESS/);
  const stub = JSON.parse(run(cwd, 'run', words, '-stub-run'));
  assert.equal(stub.report[0].total, 0);
});

test('CLI reads TypeScript, applies parameters in precedence order and prints plans', async (t) => {
  const cwd = await workspace(t);
  await writeFile(join(cwd, 'params.json'), JSON.stringify({ multiplier: 3 }));
  assert.deepEqual(JSON.parse(run(cwd, 'run', orders, '-params-file', 'params.json')).total, [165]);
  assert.deepEqual(
    JSON.parse(
      run(
        cwd,
        'run',
        orders,
        '--multiplier=4',
        '-params-file',
        'params.json',
        '--concurrency',
        '1',
      ),
    ).total,
    [220],
  );
  assert.deepEqual(JSON.parse(run(cwd, 'run', orders, '--multiplier', '-2')).total, [-110]);
  assert.match(run(cwd, 'plan', words, '--mermaid'), /p0 --> p1/);
  assert.deepEqual(
    JSON.parse(run(cwd, 'plan', words)).processes.map((p) => p.name),
    ['COUNT', 'REPORT'],
  );
});

test('CLI returns useful failures for missing inputs, invalid modules, limits and unknown runs', async (t) => {
  const cwd = await workspace(t);
  await writeFile(join(cwd, 'invalid.mjs'), 'export default 42;');
  assert.match(run(cwd, '--help'), /nextflow-ts <command>/);
  assert.match(run(cwd, '--version'), /^\d+\.\d+\.\d+/);
  assert.deepEqual(JSON.parse(run(cwd, 'log', '--json')), []);
  for (const [args, pattern] of [
    [['run'], /Expected a workflow/],
    [['run', 'invalid.mjs'], /default export/],
    [['run', words, '--concurrency', '0'], /positive integer/],
    [['run', words, '--input', 'absent', '--json'], /No files/],
    [['log', 'unknown'], /Unknown run/],
    [['plan', 'example.nf'], /TypeScript/],
    [['invalid'], /Unknown command/],
  ]) {
    const result = invoke(cwd, ...args);
    assert.equal(result.status, 1);
    assert.match(result.stderr, pattern);
    if (args.includes('--json')) assert.equal(JSON.parse(result.stdout).status, 'FAILED');
  }
});
