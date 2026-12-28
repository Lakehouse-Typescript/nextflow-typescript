# Nextflow TypeScript — Resumable data pipelines for Node.js and Bash

Connect typed channels, JavaScript functions and shell commands in a local workflow. Each task runs in its own directory, and repeated runs can reuse saved results. This independent library follows the [Nextflow dataflow model](https://docs.seqera.io/nextflow/workflow).

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/nextflow-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

<a id="run-a-pipeline"></a>

## Quick start

Use a POSIX host with Bash for the [word-count example](examples/words.mjs). Run trusted workflows from the checkout.

```sh
npm ci
npm run demo
cat results/words.json
node dist/cli.js run examples/words.mjs -resume -with-trace trace.tsv
```

The first run counts 5 and 8 words in two files and writes a total of 13. The second run reuses all three tasks and records the attempts in `trace.tsv`.

## Write a workflow

Save `start.mts` in the built checkout and run `node --experimental-strip-types start.mts`. Each price is multiplied by two, then the workflow adds the amounts to get `110`.

```ts
import { channel, workflow } from 'nextflow-typescript';

const orders = workflow('orders', { units: 2 }, ({ process, params }) => {
  const prices = channel.of(12, 18, 25);
  const rows = channel.zip(prices, channel.value(params.units));

  const amounts = process('MULTIPLY', rows, {
    run: ({ input: [price, units] }) => price * units,
  });

  return { total: amounts.sum() };
});

const result = await orders.run({ concurrency: 2 });
console.log(result.outputs.total[0]); // 110
```

Try `orders.run({ params: { units: 3 }, resume: true })` for a total of `165`.

[CLI and local installation](docs/workflows.md) · [Runtime guide](docs/runtime.md) · [Orders example](examples/orders.mts)
