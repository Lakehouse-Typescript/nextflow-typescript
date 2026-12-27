# Nextflow TypeScript

Build a data pipeline in TypeScript, run its tasks locally, and resume from saved results. Channels connect Node.js functions and Bash scripts. Each attempt gets its own working directory, and downstream processes can start as soon as their inputs arrive.

This independent implementation follows the [Nextflow dataflow model](https://docs.seqera.io/nextflow/workflow). Workflows are trusted TypeScript or JavaScript ESM modules. The runtime uses Node.js 22.15+ and the Node standard library. Shell tasks use Bash on a POSIX host.

[Features](FEATURES.md) · [Runtime guide](docs/runtime.md) · [First run](#run-a-pipeline) · [Order workflow](examples/orders.mts) · [Word count](examples/words.mjs) · [License](LICENSE)

## Run a pipeline

From the checkout, run the word-count example on two local text files.

```sh
npm ci
npm run demo
cat results/words.json
node dist/cli.js run examples/words.mjs -resume -with-trace trace.tsv
```

The first run counts 5 words in one file and 8 in the other. A Node.js task writes the total of 13 to `results/words.json`. The second run reuses all three tasks and writes an attempt trace.

To use the package in another project, run `npm pack` in the checkout and install the resulting archive with `npm install /path/to/nextflow-typescript-0.1.0.tgz`.

Try the installed example with `npx nextflow-ts run node_modules/nextflow-typescript/dist/examples/orders.mjs`. To edit it, copy `examples/orders.mts` from the installed package into your project and run `npx nextflow-ts run orders.mts`.

## Write a workflow

Save this as `start.mts` in the project where you installed the package. Run it with `node --experimental-strip-types start.mts`.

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

The price queue emits three items. The value channel supplies the same unit count to each task. `sum()` emits a single total, and `run()` returns each output channel as an array. Try `await orders.run({ params: { units: 3 }, resume: true })` for a total of **165**.

### Route optional values

Use `branch` to keep each input in the first matching output. Put a catch-all predicate last. This example counts the blank prices and keeps zero as a valid price.

```ts
const prices = channel.of<number | null>(12, null, 0, 25);
const { blank, priced } = prices.branch({
  blank: (price) => price === null,
  priced: () => true,
});
console.log(await channel.zip(blank.count(), priced.toList()).toArray());
// [[1, [12, 0, 25]]]
```

## Use the CLI

Default-export a workflow to run it from the command line. The installed commands are `nextflow-ts` and `nextflow-typescript`. In a checkout, use `node dist/cli.js`.

```sh
node dist/cli.js plan examples/words.mjs --mermaid
node dist/cli.js run examples/words.mjs --input 'examples/data/*.txt' --outdir results
node dist/cli.js run examples/orders.mts --multiplier 3 --json
node dist/cli.js log
```

`plan` loads the module and shows dependencies before any task starts. `run` prints outputs to stdout and a summary to stderr. Add `--json` for the full report. `log` lists runs in the work directory, and `log <run-id>` shows their task attempts.

## Development

| Command | What it checks |
| --- | --- |
| `npm run build` | Strict TypeScript build and declaration files |
| `npm test` | Public type examples, operators, execution, files, cache, and CLI |
| `npm run check` | Formatting, test suite, offline tarball install, and consumer smoke tests |
| `npm run check:upstream -- /absolute/path/to/nextflow` | Local comparison with an installed Nextflow runtime |

The optional [reference workflow](scripts/reference.nf) exercises 12 named outputs and a four-task shell process. The [comparison script](scripts/check-upstream.mjs) compares output values and task statuses on both fresh and resumed runs. Nextflow 26.10.9 served as the reference for these cases.

The project uses the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.
