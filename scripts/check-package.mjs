import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const cwd = await mkdtemp(join(tmpdir(), 'nextflow-consumer-'));
function run(command, args, dir = cwd) {
  return execFileSync(command, args, {
    cwd: dir,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
  });
}

try {
  const [tar] = JSON.parse(
    run('npm', ['pack', '--silent', '--json', '--pack-destination', cwd], process.cwd()),
  );
  const paths = new Set(tar.files.map((entry) => entry.path));
  for (const path of [
    'dist/index.js',
    'dist/index.d.ts',
    'dist/error-catalog.js',
    'dist/error-catalog.d.ts',
    'dist/cli.js',
    'dist/examples/orders.mjs',
    'examples/words.mjs',
    'examples/orders.mts',
    'examples/data/blue.txt',
    'examples/data/green.txt',
    'README.md',
    'FEATURES.md',
    'docs/runtime.md',
    'docs/workflows.md',
    'LICENSE',
    'NOTICE',
  ]) {
    assert.ok(paths.has(path), 'Missing ' + path);
  }
  assert.ok(
    [...paths].every((path) => !path.match(/^(test|work|src|scripts|node_modules|results)\//)),
  );
  await writeFile(
    join(cwd, 'package.json'),
    JSON.stringify({ name: 'workflow-consumer', private: true, type: 'module' }),
  );
  run('npm', [
    'install',
    '--ignore-scripts',
    '--offline',
    '--no-fund',
    '--no-audit',
    './' + tar.filename,
  ]);
  const pkg = join(cwd, 'node_modules', 'nextflow-typescript');
  const cli = join(cwd, 'node_modules', '.bin', 'nextflow-ts');
  for (const alias of ['nextflow-ts', 'nextflow-typescript']) {
    assert.match(
      run(join(cwd, 'node_modules', '.bin', alias), ['--help']),
      /nextflow-ts <command>/,
    );
  }
  const example = join(pkg, 'examples', 'words.mjs');
  const result = JSON.parse(run(cli, ['run', example, '--json']));
  assert.equal(result.outputs.report[0].total, 13);
  const cached = JSON.parse(run(cli, ['run', example, '--json', '-resume']));
  assert.deepEqual(
    cached.tasks.map((task) => task.status),
    ['CACHED', 'CACHED', 'CACHED'],
  );
  await copyFile(join(pkg, 'examples', 'orders.mts'), join(cwd, 'orders.mts'));
  for (const target of [join(pkg, 'dist', 'examples', 'orders.mjs'), 'orders.mts']) {
    const orders = JSON.parse(run(cli, ['run', target, '--json']));
    assert.deepEqual(orders.outputs.total, [110]);
  }
  await copyFile('test/types/consumer.mts', join(cwd, 'consumer.mts'));
  const errors = `
    import * as api from 'nextflow-typescript';
    import { CommandError, TaskError, WorkflowError } from 'nextflow-typescript/errors';
    if (CommandError !== api.CommandError || TaskError !== api.TaskError || WorkflowError !== api.WorkflowError)
      throw new Error('Expected the same error classes at both entry points');
  `;
  await writeFile(join(cwd, 'errors.mts'), errors);
  run(process.execPath, ['--input-type=module', '-e', errors]);
  await writeFile(
    join(cwd, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2023',
        module: 'NodeNext',
        strict: true,
        noEmit: true,
        types: ['node'],
        typeRoots: [resolve('node_modules/@types')],
      },
    }),
  );
  const readme = await readFile(join(pkg, 'README.md'), 'utf8');
  const code = readme.match(/```ts\n([\s\S]+?)```/);
  assert.ok(code);
  await writeFile(join(cwd, 'start.mts'), code[1]);
  const guide = await readFile(join(pkg, 'docs', 'runtime.md'), 'utf8');
  for (const [index, sample] of [...guide.matchAll(/```ts\n([\s\S]+?)```/g)].entries()) {
    await writeFile(join(cwd, 'guide-' + index + '.mts'), sample[1]);
  }
  const routing = await readFile(join(pkg, 'docs', 'workflows.md'), 'utf8');
  const branch = routing.match(/```ts\n([\s\S]+?)```/);
  assert.ok(branch);
  await writeFile(
    join(cwd, 'routing.mts'),
    "import { channel } from 'nextflow-typescript';\n" + branch[1],
  );
  run(resolve('node_modules/.bin/tsc'), ['-p', cwd]);
  const output = run(process.execPath, ['--experimental-strip-types', 'start.mts']);
  assert.match(output, /110/);
  const routed = run(process.execPath, ['--experimental-strip-types', 'routing.mts']);
  assert.deepEqual(JSON.parse(routed), [[1, [12, 0, 25]]]);
  console.log(
    'Verified',
    tar.filename,
    '(' + tar.size + ' bytes), CLI aliases, both examples, resume, consumer types and README.',
  );
} finally {
  await rm(cwd, { recursive: true, force: true });
}
