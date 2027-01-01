# Nextflow workflows and CLI

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Install a local build](#install-a-local-build) · [Channel routing](#channel-routing) · [Use the CLI](#use-the-cli)

## Install a local build

To use the package in another project, run `npm pack` in the checkout and install the resulting archive with `npm install /path/to/nextflow-typescript-0.1.0.tgz`.

Try the installed example with `npx nextflow-ts run node_modules/nextflow-typescript/dist/examples/orders.mjs`. To edit it, copy `examples/orders.mts` from the installed package into your project and run `npx nextflow-ts run orders.mts`.

## Channel routing

Start with the [order workflow](../README.md#write-a-workflow) and its `channel` import.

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

The optional [reference workflow](https://github.com/Lakehouse-Typescript/nextflow-typescript/blob/main/scripts/reference.nf) exercises 12 named outputs and a four-task shell process. The [comparison script](https://github.com/Lakehouse-Typescript/nextflow-typescript/blob/main/scripts/check-upstream.mjs) compares output values and task statuses on both fresh and resumed runs. Nextflow 26.10.9 served as the reference for these cases.

The project uses the [Apache License 2.0](../LICENSE). See [NOTICE](../NOTICE) for attribution.
