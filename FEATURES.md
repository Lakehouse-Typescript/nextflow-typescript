# Features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line)

Nextflow TypeScript 0.1 runs trusted ESM workflow modules on a local host. The [runtime guide](docs/runtime.md) explains how to choose channel types, schedule tasks, stage files and reuse outputs.

## Channels

| Operation | API | Behavior |
| --- | --- | --- |
| Create a queue | `channel.of`, `fromList`, `from`, `empty` | Consume values, iterables and async producers on demand |
| Share a value | `channel.value`, `channel.zip` | Reuse singleton inputs for each queue item |
| Read files | `file`, `channel.fromPath`, `channel.fromFilePairs`, `splitText` | Find files by glob, form groups and stream lines |
| Transform | `map`, `filter`, `flatMap`, `flatten`, `view` | Transform, select, expand and inspect emissions |
| Select | `first`, `last`, `take`, `ifEmpty`, `unique`, `distinct` | Limit results, supply defaults and remove repeated values |
| Route | `branch`, `mix`, `concat` | Route by first match, merge as ready or concatenate in order |
| Group | `tuple`, `groupTuple`, `collate` | Group by columns or batch consecutive items |
| Match | `join`, `combine` | Pair by key or form every matching combination |
| Aggregate | `count`, `sum`, `reduce`, `toList`, `toSortedList`, `collect` | Emit one result for downstream consumption |
| Consume | `toArray`, `for await` | Materialize a standalone channel or iterate over it |

## Workflows and tasks

| Capability | API |
| --- | --- |
| Named outputs, parameters and reusable stages | `workflow`, `params`, `scope` |
| Node.js tasks and Bash commands | `process`, `run`, `script`, `shell`, `env`, `stdin`, `output` |
| Staging, output discovery and publishing | `FileRef`, `task.output`, `task.outputs`, `publishDir` |
| Scheduling | `concurrency`, `cpus`, `maxForks`, `fair`, `when`, `tag` |
| Recovery and cancellation | `errorStrategy`, `maxRetries`, `timeoutMs`, `signal` |
| Repeatable runs | `workDir`, `cache`, `cacheKey`, `resume`, `stub`, `stubRun` |
| Inspection | `plan`, `mermaid`, `trace`, `history`, `WorkflowError.report` |

## Reference behavior

The local comparison covers mapping, filtering, grouping, joining, combining, batches, adjacent and global deduplication, collection, empty inputs, fallback values and a shared process input. It also verifies four fresh task executions and four cache hits. See the upstream references for [processes](https://docs.seqera.io/nextflow/process), [operators](https://docs.seqera.io/nextflow/reference/operator) and [resuming work](https://docs.seqera.io/nextflow/cache-and-resume).

The package defines its own TypeScript API, work directory layout, cache format and CLI. Use the [orders example](examples/orders.mts) for typed channel composition and the [word-count example](examples/words.mjs) for file and shell tasks.
