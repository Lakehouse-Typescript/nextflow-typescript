import {
  channel,
  type Channel,
  type FileRef,
  type ProcessOptions,
  shell,
  tuple,
  workflow,
} from 'nextflow-typescript';

const pairs = channel.of(tuple('a', 1), tuple('b', 2));
const grouped: Channel<[string, number[]]> = pairs.groupTuple();
const joined: Channel<[string, number, boolean]> = pairs.join(channel.of(tuple('a', true)));
const zip: Channel<[number, string, boolean]> = channel.zip(
  channel.of(1, 2),
  channel.value('a'),
  true,
);
const files: Channel<FileRef> = channel.fromPath('*.txt');
const stream: Channel<string> = channel
  .fromList([1, 2, 3])
  .map((n) => (n === 1 ? null : String(n)));
const batches: Channel<number[]> = channel.of(1, 2, 3).collate(2);
const keep: Channel<number> = channel.of(1, 2).filter((n) => n > 0);
const double: ProcessOptions<number, number> = { run: ({ input }) => input * 2 };

const flow = workflow('prices', { scale: 2 }, ({ process, params }) => {
  const numeric = process('A', channel.of(1, 2), double);
  const input: Channel<number> = process('TOTAL', numeric, {
    run: async ({ input }) => input * params.scale,
  });
  const output: Channel<string> = process('B', files, {
    script: ({ input }) => shell`cat ${input}`,
  });
  const lengths: Channel<number> = process('C', output, {
    script: 'wc -c',
    stdin: ({ input }) => input,
    output: ({ stdout }) => Number(stdout),
  });
  return { input, output, lengths };
});
const result = await flow.run({ params: { scale: 3 } });
const values: number[] = result.outputs.input;
const text: string[] = result.outputs.output;
const lengths: number[] = result.outputs.lengths;
const single = workflow('single', ({ process }) =>
  process('TEXT', 'ok', { run: ({ input }) => input.length }),
);
const sizes: number[] = (await single.run()).outputs;
void [grouped, joined, zip, stream, batches, keep, values, text, lengths, sizes];

// @ts-expect-error A string parameter would break numeric multiplication.
flow.plan({ scale: '3' });
// @ts-expect-error The declared outputs have specific names.
result.outputs.unknown;
// @ts-expect-error A string channel cannot be summed.
stream.sum();
// @ts-expect-error A process uses exactly one implementation.
const both: ProcessOptions<number, number> = { run: ({ input }) => input, script: 'echo x' };
void both;
// @ts-expect-error Bash emits strings by default. A numeric result needs an output function.
const numericScript: ProcessOptions<string, number> = { script: 'wc -l' };
void numericScript;
