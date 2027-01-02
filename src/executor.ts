import { TaskStore, inspectOutput } from './cache.js';
import { Resources } from './resources.js';
import { CommandError, runShell } from './shell.js';
import type { ProcessOptions, TaskContext, TaskRecord, RunReport } from './types.js';
import { encode, hashOf, prepareInput } from './values.js';
import { render, taskContext } from './task-context.js';

export class TaskError extends Error {
  readonly task: TaskRecord;
  constructor(task: TaskRecord, cause: unknown) {
    super(
      task.process +
        ' (' +
        task.tag +
        ') failed on attempt ' +
        task.attempt +
        ': ' +
        message(cause) +
        (task.workDir ? '\nWork directory: ' + task.workDir : ''),
      { cause },
    );
    this.name = 'TaskError';
    this.task = task;
  }
}

export function message(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

interface Execution {
  report: RunReport;
  params: unknown;
  store: TaskStore;
  resources: Resources;
  controller: AbortController;
  resume: boolean;
  stubRun: boolean;
}

async function execute<T, R>(
  options: ProcessOptions<T, R>,
  context: TaskContext<T>,
  stub: boolean,
): Promise<{ output: R; commandHash?: string }> {
  if (stub && options.stub) return { output: await options.stub(context) };
  if (options.run) return { output: await options.run(context) };
  const { script, stdin, commandHash } = await render(options, context);
  const result = await runShell(context.workDir, script, context.signal, options.env, stdin);
  const output = options.output
    ? await options.output({ ...context, ...result })
    : (result.stdout as R);
  return { output, commandHash };
}

async function executeAttempt<T, R>(
  options: ProcessOptions<T, R>,
  context: TaskContext<T>,
  stub: boolean,
) {
  context.signal.throwIfAborted();
  if (options.timeoutMs === undefined) return execute(options, context, stub);
  // Keep Node alive when the deadline is the only event a callback awaits.
  const deadline = new AbortController();
  const signal = AbortSignal.any([context.signal, deadline.signal]);
  const timer = setTimeout(
    () => deadline.abort(new DOMException('Task timed out', 'TimeoutError')),
    options.timeoutMs,
  );
  try {
    const result = await execute(options, { ...context, signal }, stub);
    signal.throwIfAborted();
    return result;
  } finally {
    clearTimeout(timer);
  }
}

export function taskRunner<T, R>(
  execution: Execution,
  name: string,
  options: ProcessOptions<T, R>,
) {
  const { report, store, resources, controller, resume, stubRun } = execution;
  const { signal } = controller;
  const cpus = options.cpus ?? 1;
  const stub = stubRun && !!options.stub;
  const occurrences = new Map<string, number>();
  const definition = hashOf({
    schema: 2,
    workflow: report.name,
    name,
    cpus,
    stub,
    executor: options.run ? 'node' : 'bash',
    command: String(stub ? options.stub : (options.run ?? options.script)),
    output: options.output?.toString(),
    stdin: options.stdin?.toString(),
    env: options.env,
    params: encode(execution.params),
    key: encode(options.cacheKey),
  });
  const strategy = options.errorStrategy ?? (options.maxRetries ? 'retry' : 'terminate');
  const retries = strategy === 'retry' ? (options.maxRetries ?? 1) : 0;

  async function run(input: T, index: number) {
    let tag = String(index + 1);
    let key: string | undefined;
    let prepared: Awaited<ReturnType<typeof prepareInput<T>>> | undefined;
    for (let attempt = 1; ; attempt++) {
      signal.throwIfAborted();
      const started = Date.now();
      const record: TaskRecord = {
        process: name,
        index: index + 1,
        tag,
        cpus,
        attempt,
        startedAt: new Date(started).toISOString(),
        durationMs: 0,
        status: 'FAILED',
      };
      report.tasks.push(record);
      try {
        if (!prepared) {
          tag = record.tag =
            typeof options.tag === 'function' ? String(options.tag(input)) : (options.tag ?? tag);
          if (options.when && !(await options.when(input))) {
            record.status = 'SKIPPED';
            return undefined;
          }
          prepared = await prepareInput(input);
          const base = hashOf([definition, prepared.encoded, [...prepared.hashes]]);
          const count = occurrences.get(base) ?? 0;
          occurrences.set(base, count + 1);
          key = hashOf([base, count]);
        }
        record.hash = key!;
        const publish =
          typeof options.publishDir === 'function' ? options.publishDir(input) : options.publishDir;
        if (attempt === 1 && resume && options.cache !== false) {
          const cached = await store.lookup(key!);
          // A template can close over values outside the workflow parameters.
          // Re-render in the original directory to compare the exact command.
          if (
            cached &&
            (stub ||
              options.run ||
              (
                await render(
                  options,
                  taskContext(prepared, name, cpus, cached.dir, cached.attempt, signal),
                )
              ).commandHash === cached.commandHash)
          ) {
            signal.throwIfAborted();
            record.workDir = cached.dir;
            if (publish) await store.publish(cached.dir, cached.files, publish);
            record.status = 'CACHED';
            return cached.output as R;
          }
        }
        const dir = (record.workDir = await store.directory(key!));
        await prepared.stage(dir);
        const { output, commandHash } = await executeAttempt(
          options,
          taskContext(prepared, name, cpus, dir, attempt, signal),
          stub,
        );
        signal.throwIfAborted();
        const result = await inspectOutput(dir, output);
        signal.throwIfAborted();
        if (publish) await store.publish(dir, result.files, publish);
        if (options.cache !== false)
          await store.save({ key: key!, dir, attempt, commandHash, ...result });
        if (options.script && !stub) record.exitCode = 0;
        record.status = 'COMPLETED';
        return output;
      } catch (cause) {
        record.error = message(cause);
        if (cause instanceof CommandError) record.exitCode = cause.exitCode;
        if (signal.aborted) {
          record.status = 'CANCELLED';
          throw signal.reason;
        }
        if (attempt <= retries) {
          record.status = 'RETRY';
          continue;
        }
        if (strategy === 'ignore') {
          record.status = 'IGNORED';
          return undefined;
        }
        throw new TaskError(record, cause);
      } finally {
        record.durationMs = Date.now() - started;
      }
    }
  }

  return async (input: T, index: number) => {
    try {
      return await resources.use(cpus, () => run(input, index));
    } catch (error) {
      controller.abort(error);
      throw error;
    }
  };
}

export type { Execution };

export function isTaskError(error: unknown): error is TaskError {
  return error instanceof TaskError;
}
