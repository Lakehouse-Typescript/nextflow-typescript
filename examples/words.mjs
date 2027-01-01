// Run `npm run demo` from the repository root.

import { writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { channel, shell, workflow } from 'nextflow-typescript';

const data = fileURLToPath(new URL('./data/', import.meta.url));

export default workflow(
  'words',
  { input: data + '*.txt', outdir: 'results' },
  ({ process, params }) => {
    const files = channel.fromPath(params.input, { checkIfExists: true });
    const counts = process('COUNT', files, {
      tag: (input) => input.name,
      script: ({ input }) => shell`wc -w < ${input}`,
      output: ({ input, stdout }) => ({ name: input.name, words: Number(stdout) }),
      stub: ({ input }) => ({ name: input.name, words: 0 }),
    });

    const report = process(
      'REPORT',
      counts.toSortedList((a, b) => a.name.localeCompare(b.name)),
      {
        publishDir: params.outdir,
        async run({ input, output }) {
          const path = output('words.json');
          const total = input.reduce((sum, row) => sum + row.words, 0);
          await writeFile(path.path, JSON.stringify({ files: input, total }, null, 2) + '\n');
          return { total, path };
        },
      },
    );
    return { report };
  },
);
