import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { channel, shell, workflow } from 'nextflow-typescript';

const directory = await mkdtemp(join(tmpdir(), 'nextflow-comparison-'));
const binary = process.argv[2] ?? 'nextflow';
const reference = resolve('scripts/reference.nf');
const flow = workflow('comparison', ({ process }) => {
  const numbers = channel.of(1, 2, 3, 4);
  const duplicates = channel.of(1, 1, 2, 1, 3);
  const double = process('DOUBLE', channel.zip(numbers, channel.value(2)), {
    script: ({ input: [n, factor] }) => shell`n=${n}
factor=${factor}
echo $((n * factor))`,
    output: ({ stdout }) => Number(stdout.trim()),
  });
  return {
    map: numbers.map((n) => (n % 2 === 0 ? n * n : null)).toList(),
    collate: numbers.collate(3).toList(),
    filter: numbers.filter((n) => n > 2).toList(),
    empty: channel.empty().toList(),
    fallback: channel.empty().collect().ifEmpty([9]),
    collect: channel.of([1, 2], [3, 4]).collect(),
    distinct: duplicates.distinct().toList(),
    unique: duplicates.unique().toList(),
    groups: channel.of([1, 2], [2, 3], [1, 4]).groupTuple().toList(),
    join: channel
      .of([1, 5], [2, 6])
      .join(channel.of([2, 8], [1, 7]))
      .toSortedList((a, b) => a[0] - b[0]),
    combine: channel
      .of(1, 2)
      .combine(channel.of(3, 4))
      .map(([x, y]) => 10 * x + y)
      .toSortedList(),
    double: double.toSortedList(),
  };
});

try {
  for (const resume of [false, true]) {
    const trace = resume ? 'second.tsv' : 'first.tsv';
    const args = ['run', reference, '-ansi-log', 'false', '-with-trace', trace];
    if (resume) args.push('-resume');
    const output = execFileSync(binary, args, {
      cwd: directory,
      encoding: 'utf8',
      timeout: 120000,
      env: { ...process.env, NXF_OFFLINE: 'true' },
    });
    const expected = Object.fromEntries(
      output
        .split('\n')
        .filter((line) => line.startsWith('NFX|'))
        .map((line) => {
          const [, key, value] = line.split('|');
          return [key, [JSON.parse(value)]];
        }),
    );
    const { tasks, outputs } = await flow.run({ workDir: join(directory, 'ts-work'), resume });
    assert.deepEqual(outputs, expected);
    const [header, ...rows] = (await readFile(join(directory, trace), 'utf8')).trim().split('\n');
    const column = header.split('\t').indexOf('status');
    const statuses = rows.map((row) => row.split('\t')[column]);
    assert.deepEqual(statuses, Array(4).fill(resume ? 'CACHED' : 'COMPLETED'));
    assert.deepEqual(
      tasks.map((task) => task.status),
      statuses,
    );
    console.log(
      Object.keys(expected).length,
      'matching outputs and',
      tasks.length,
      statuses[0],
      'tasks',
    );
  }
} finally {
  await rm(directory, { force: true, recursive: true });
}
