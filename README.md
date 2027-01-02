# Nextflow TypeScript - Run resumable workflows with Node.js and Bash

Connect JavaScript functions and Bash commands in a local workflow. Each task has its own directory, and typed channels carry results between tasks. This independent library follows the [Nextflow dataflow model](https://docs.seqera.io/nextflow/workflow).

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/nextflow-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

<a id="run-a-pipeline"></a>

## Quick start

The [word-count example](examples/words.mjs) runs twice so you can see what `-resume` reuses. Start in the repository root on a POSIX system with Bash. Use workflows you trust.

```sh
npm ci
npm run demo
cat results/words.json
node dist/cli.js run examples/words.mjs -resume -with-trace trace.tsv
```

Open `results/words.json` to see the two counts (5 and 8) and their total (13). On the second run, `trace.tsv` marks all three tasks as `CACHED`, including the report.

## Write a workflow

Save this as `start.mts` in the repository root and run `node --experimental-strip-types start.mts`. Two units of each product cost `110` in total.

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

For three units each, use `await orders.run({ params: { units: 3 }, resume: true })`. The total rises to `165`.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `nextflow-ts`.

Run `node dist/cli.js plan ./examples/words.mjs --mermaid` to see the edge from `COUNT` to `REPORT`. Compare that graph with the completed and reused steps in the trace.

[CLI and local installation](docs/workflows.md) · [Runtime guide](docs/runtime.md) · [Orders example](examples/orders.mts)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `nextflow-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `nextflow-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/nextflow-ts" --version
```
