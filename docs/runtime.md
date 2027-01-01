# Runtime guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Choose a channel](#choose-a-channel) · [Compose stages](#compose-stages) · [Run local tasks](#run-local-tasks) · [Resume and inspect a run](#resume-and-inspect-a-run) · [CLI parameters](#cli-parameters)

## Choose a channel

Use `channel.of('a', 'b')` for successive inputs, `channel.fromList(items)` for an iterable, and `channel.value(items)` to pass an entire list to a single task. A plain process input also acts as a value. A process with a value input emits a value that can be reused downstream.

```ts
import { channel, tuple } from 'nextflow-typescript';

const prices = channel.of(tuple('pen', 3), tuple('pad', 7));
const quantities = channel.of(tuple('pad', 2), tuple('pen', 4));
const totals = prices.join(quantities).map(([name, price, units]) => tuple(name, price * units));
console.log(await totals.toSortedList((a, b) => a[0].localeCompare(b[0])).toArray());
// [[['pad', 14], ['pen', 12]]]
```

Use `join` to match records by key. The default key is column zero. Set `by` to a column number or an array of column numbers. Set `failOnDuplicate` or `failOnMismatch` for strict validation. For repeated keys, `join` pairs arrivals one to one and `combine(right, { by: 0 })` produces every matching combination.

Use `remainder: true` to emit unmatched records with null padding. Keep a consistent number of columns within each input. The left and right inputs can have different widths. Each missing value column contributes one `null`. An entirely empty input contributes one `null`.

Use `channel.zip` for positional pairing. Each row uses one item from each queue and reuses each value. The shortest queue determines the number of rows. With only values, the result is one value.

Set `fair: true` on the process feeding `collate` when batches should contain the same items on every run. Parallel tasks can finish in a different order on resume. Stable batches preserve downstream cache hits. For an order-independent collection, use `toSortedList` with a comparator before passing it to a process.

| Example | Emissions |
| --- | --- |
| `channel.empty().collect()` | Zero items |
| `channel.empty().toList()` | One empty list |
| `channel.of([1, 2], [3]).collect()` | One list containing 1, 2, 3 |
| `channel.of([1, 2], [3]).toList()` | One list containing both original lists |
| `channel.of(1, 1, 2, 1).distinct()` | 1, 2, 1 |
| `channel.of(1, 1, 2, 1).unique()` | 1, 2 |

`map` skips null and undefined results. `branch` evaluates predicates in property order and uses the first match. Add a final `() => true` predicate for a catch-all branch. `groupTuple({ size: 4, remainder: true })` emits complete groups as soon as four items share a key, then emits partial groups at the end.

A workflow shares each channel between its readers. Standalone iteration creates a fresh session. For a repeatable asynchronous source, use `channel.from(signal => createStream(signal))`. Pass the signal to long waits and I/O. It fires when the run is cancelled or the last reader stops early. Other readers can keep consuming a shared source after one branch finishes.

A reader that falls behind keeps its pending items in memory. For large data sets, pass file references, aggregate incrementally and return compact summaries. The workflow materializes returned channels into arrays and retains a record per task attempt.

## Compose stages

A workflow builder connects processes synchronously. Return one channel, an object of named channels, or use a terminal process for side effects. All declared processes run. The builder also runs during planning, so put data access in a channel factory or a process body.

```ts
import { channel, workflow, type WorkflowContext } from 'nextflow-typescript';

function subtotal({ process }: WorkflowContext<{ tax: number }>) {
  return process('SUM', channel.of(4, 5).sum(), { run: ({ input }) => input });
}

export default workflow('departments', { tax: 0.2 }, ({ scope, params }) => {
  const east = scope('east', subtotal);
  const west = scope('west', subtotal);
  return east.mix(west).sum().map(amount => amount * (1 + params.tax));
});
```

The process names `east.SUM` and `west.SUM` distinguish attempts in the plan, cache and trace. Use an imported function for a stage shared across modules. Names begin with a letter or underscore and may also contain digits, dots and hyphens.

## Run local tasks

A task context provides `input`, `name`, `workDir`, `attempt`, `cpus`, `signal`, `output(path)` and `outputs(pattern)`. A Node.js `run` callback returns a value or promise. An undefined return completes the task with zero emissions.

A Bash `script` can be a string or a function of the task context. The shell uses `-e`, `-u` and `pipefail`. The default result is stdout as a UTF-8 string, including the trailing newline. Use an `output` callback to select files or compute a value from `stdout`, `stderr` and `exitCode`.

```ts
import { channel, shell, workflow } from 'nextflow-typescript';

export default workflow('uppercase', ({ process }) => {
  const files = channel.fromPath('input/*.txt', { checkIfExists: true });
  return process('UPPER', files, {
    tag: input => input.name,
    script: ({ input }) => shell`tr '[:lower:]' '[:upper:]' < ${input} > ${input.name + '.upper'}`,
    output: ({ input, output }) => output(input.name + '.upper'),
    publishDir: 'results',
  });
});
```

Run trusted workflows with the filesystem permissions and environment you intend for the tasks. `shell` quotes each interpolation as a complete Bash word. Use it in an unquoted word position. An array expands to separate quoted words. For arithmetic, assign each value to a shell variable first. Use `stdin` for text input and `env` for additional environment variables. For large results, direct the command to write a file.

### File lifecycle

1. Create a `FileRef` with `file(path)` or a file channel factory. Paths resolve against the current directory, with a `cwd` option for glob factories. `fromPath` returns unique files in lexical order. `fromFilePairs('*_{1,2}.txt')` groups by wildcard prefix. Set `size: -1` for groups of any size or pass a custom `key` function.
2. The executor copies file references from nested task inputs into the attempt directory by basename. Use distinct basenames. Inside the task, `input.path` points to the staged copy. For line processing, `splitText({ by: 10 })` streams up to ten lines per chunk, each ending in a newline.
3. Return `output('report.txt')` for a single result or `await outputs('parts/*.txt')` for sorted glob matches. Output globs select generated files. Set `{ optional: true }` for an empty list when a glob has zero matches. Each returned file must resolve inside the attempt directory.
4. `publishDir` copies returned files to a destination while preserving relative paths. Choose a distinct destination for each task, such as `publishDir: input => 'results/' + input.name`. Publication replaces existing files by atomic rename. Two tasks targeting the same file in a run raise a collision error.
5. Pass the returned channel to downstream processes. The value retains its work directory location and can be staged again. The CLI serializes file references as absolute paths and bigint values as decimal strings.

<a id="scheduling-and-failures"></a>

### Scheduling and recovery

| Setting | Behavior |
| --- | --- |
| `run({ concurrency, cpus })` | Limit simultaneous tasks and total requested CPU slots. The host's available parallelism supplies the default concurrency. |
| `cpus` on a process | Reserve this many slots per task, default 1. The task can pass the count to its own tools. |
| `maxForks` | Limit active tasks of one process within the run budget. |
| `fair: true` | Emit in input order. The default is completion order. |
| `when`, `tag` | Filter tasks before staging and label their trace rows. |
| `errorStrategy` | Choose `terminate` for fail-fast execution, `ignore` to continue with successful siblings, or `retry` to repeat a failed task. |
| `maxRetries` | Set the number of extra attempts. A positive value selects retry by default. Explicit retry defaults to one extra attempt. |
| `timeoutMs` | Apply a deadline to each attempt's execution. Bash receives a termination signal. Node callbacks use the supplied `AbortSignal` for cooperative cancellation. |
| `stubRun: true` | Run each available `stub` callback, with ordinary execution for the other processes. |

Node callbacks share the host event loop. Use asynchronous I/O for concurrency and external programs for CPU-intensive work. CPU slots coordinate scheduling. Pass the task's signal to cancellable operations. Use `run({ signal })` to cancel a whole run.

## Resume and inspect a run

Successful attempts write cache entries automatically. Set `resume: true` or pass `-resume` to read them. Keep the same work directory across runs. A cache hit verifies the original directory and the content of every returned file, then republishes outputs as needed.

Task identity includes the workflow and process names, callback source or script, explicit environment, CPU request, parameters, cache key, stub selection, typed input data, input file paths and content, and the occurrence number of identical inputs. Bash templates and stdin are rendered again for comparison. Keep template generation deterministic and free of side effects.

For values captured by JavaScript closures, imported helper versions, tool versions and inherited environment settings that affect results, include a version or structured value in `cacheKey`. Set `cache: false` for tasks that should execute on every run. Reusable task values include plain objects, arrays, strings, booleans, finite numbers, bigints, dates, file references, null and undefined.

The default work directory is `work`. Each Bash attempt leaves `.command.sh`, `.command.out`, `.command.err` and `.exitcode` in its directory. The runtime reserves these names. Run reports live under `.nextflow-ts/runs` and cache entries under `.nextflow-ts/cache` inside the work directory. Keep these files private when handling sensitive data.

Use `history(workDir)` or `nextflow-ts log -work-dir work` to find the run ID. Pass the ID to `log` to see each attempt. Import `WorkflowError`, `TaskError` and `CommandError` from `nextflow-typescript/errors` or the main package. A failed run throws `WorkflowError` with its `report` and original `cause`. For a failed task the cause is a `TaskError` with a task record. A failed command provides a nested `CommandError` with stderr and the exit code.

## CLI parameters

```sh
nextflow-ts plan orders.mts --mermaid
nextflow-ts run orders.mts -params-file params.json --multiplier 3 --concurrency 4
nextflow-ts run orders.mts -resume -work-dir work -with-trace trace.tsv --json
nextflow-ts log -work-dir work --json
```

Workflow defaults apply first, then a JSON parameter file, then command-line parameters. Use `--key value` or `--key=value`. Values that parse as JSON retain their JSON types. Other values become strings. A bare parameter sets a boolean flag to true. Use `--help` to see the options reserved by the CLI.

Use `--label ""` for an empty string, `--delta -2` for a negative number and `--prefix=--draft` for a string that looks like an option. Use switches such as `-resume` and `--json` on their own. For a path starting with a dash, use `-work-dir=-work` or `-work-dir ./-work`.
