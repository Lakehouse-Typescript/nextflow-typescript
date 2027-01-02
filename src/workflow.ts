import { randomUUID } from 'node:crypto';
import { availableParallelism } from 'node:os';
import { TaskStore } from './cache.js';
import { asChannel, Channel } from './channel.js';
import { type Execution, message, taskRunner } from './executor.js';
import { saveReport } from './reports.js';
import { Resources } from './resources.js';
import { arrayOf, concurrent, positive, Session } from './streams.js';
import type {
  Collected,
  Plan,
  ProcessOptions,
  RunOptions,
  RunReport,
  RunResult,
  WorkflowContext,
  WorkflowOutputs,
} from './types.js';

export class WorkflowError extends Error {
  readonly report: RunReport;
  constructor(report: RunReport, cause: unknown) {
    super(message(cause), { cause });
    this.name = 'WorkflowError';
    this.report = report;
  }
}

type Builder<P, O> = (context: WorkflowContext<P>) => O;

function validateName(name: string) {
  if (typeof name !== 'string' || !/^[A-Za-z_][\w.-]*$/.test(name))
    throw new TypeError('Invalid workflow or process name: ' + name);
}

function validateOptions<T, R>(options: ProcessOptions<T, R>) {
  if ((typeof options.run === 'function') === (options.script !== undefined))
    throw new TypeError('Specify one of run or script');
  if (options.maxForks !== undefined) positive(options.maxForks, 'maxForks');
  if (options.cpus !== undefined) positive(options.cpus, 'cpus');
  if (options.timeoutMs !== undefined && positive(options.timeoutMs, 'timeoutMs') > 2147483647)
    throw new RangeError('timeoutMs exceeds the timer limit');
  if (
    options.maxRetries !== undefined &&
    (!Number.isSafeInteger(options.maxRetries) || options.maxRetries < 0)
  )
    throw new RangeError('maxRetries must be a nonnegative integer');
  if (
    options.errorStrategy !== undefined &&
    !['terminate', 'ignore', 'retry'].includes(options.errorStrategy)
  )
    throw new TypeError('Unknown errorStrategy');
}

export class Workflow<P extends object, O extends WorkflowOutputs> {
  readonly name: string;
  private readonly defaults: P;
  private readonly builder: Builder<P, O>;

  constructor(name: string, defaults: P, builder: Builder<P, O>) {
    validateName(name);
    this.name = name;
    this.defaults = defaults;
    this.builder = builder;
  }

  private graph(params: P, execution?: Execution) {
    const plan: Plan = { name: this.name, processes: [], outputs: {} };
    const processes = new Map<string, Channel<unknown>>();
    function process<T, R = string>(
      name: string,
      input: Channel<T> | T,
      options: ProcessOptions<T, R>,
    ) {
      validateName(name);
      validateOptions(options);
      if (processes.has(name)) throw new Error('Duplicate process name: ' + name);
      const source = asChannel(input);
      const cpus = options.cpus ?? 1;
      if (execution && cpus > execution.resources.cpus)
        throw new RangeError(name + ' requests more CPUs than available');
      plan.processes.push({
        name,
        needs: [...source.dependencies],
        executor: options.run ? 'node' : 'bash',
        cpus,
        maxForks: options.maxForks,
      });
      const result = new Channel<Exclude<R, void>>(
        source.kind,
        (session) => {
          if (!execution) throw new Error('Use workflow.run() to execute processes');
          const run = taskRunner(execution, name, options);
          const items = concurrent(
            session.read(source),
            Math.min(options.maxForks ?? Infinity, execution.resources.concurrency),
            options.fair ?? false,
            execution.controller,
            run,
          );
          return (async function* () {
            for await (const item of items) if (item !== undefined) yield item as Exclude<R, void>;
          })();
        },
        [name],
      );
      processes.set(name, result);
      return result;
    }
    Object.freeze(params);
    function context(prefix: string): WorkflowContext<P> {
      return {
        params,
        process: (name, input, options) => {
          validateName(name);
          return process(prefix + name, input, options);
        },
        scope(name, build) {
          validateName(name);
          return build(context(prefix + name + '.'));
        },
      };
    }
    const result = this.builder(context(''));
    const single = result instanceof Channel;
    if (
      result !== undefined &&
      !single &&
      (!result || Object.getPrototypeOf(result) !== Object.prototype)
    ) {
      throw new TypeError('A workflow returns a channel, a record of named channels or void');
    }
    const entries = Object.entries(single ? { result } : (result ?? {})) as [
      string,
      Channel<unknown>,
    ][];
    plan.outputs = Object.fromEntries(
      entries.map(([name, output]) => {
        if (!(output instanceof Channel))
          throw new TypeError('Expected a channel for output ' + name);
        return [name, [...output.dependencies]];
      }),
    );
    return { plan, processes, entries, single };
  }

  plan(params: Partial<P> = {}): Plan {
    return this.graph({ ...this.defaults, ...params }).plan;
  }

  async run(options: RunOptions<P> = {}): Promise<RunResult<O>> {
    const started = Date.now();
    const store = new TaskStore(options.workDir ?? 'work');
    const controller = new AbortController();
    const concurrency = options.concurrency ?? availableParallelism();
    const resources = new Resources(
      concurrency,
      options.cpus ?? Math.max(concurrency, availableParallelism()),
      controller.signal,
    );
    const report: RunReport = {
      id: randomUUID(),
      name: this.name,
      workDir: store.root,
      startedAt: new Date(started).toISOString(),
      durationMs: 0,
      status: 'SUCCESS',
      tasks: [],
    };
    const session = new Session(controller.signal);
    const abort = () => controller.abort(options.signal?.reason);
    options.signal?.addEventListener('abort', abort, { once: true });
    const running: Promise<unknown>[] = [];
    let outputs: Collected<O>;
    try {
      options.signal?.throwIfAborted();
      const params = { ...this.defaults, ...options.params };
      const graph = this.graph(params, {
        params,
        report,
        store,
        resources,
        controller,
        resume: !!options.resume,
        stubRun: !!options.stubRun,
      });
      // Register all subscriptions before pulling. A terminal process also runs
      // when the workflow only uses its published files or other side effects.
      const outputsToRead = graph.entries.map(([name, output]) => ({
        name,
        items: session.read(output),
      }));
      const sinks = Array.from(graph.processes.values(), (source) => session.read(source));
      const results = outputsToRead.map(({ name, items }) =>
        arrayOf(items).then((values) => [name, values] as const),
      );
      running.push(
        ...results,
        ...sinks.map(async (source) => {
          for await (const _ of source) controller.signal.throwIfAborted();
        }),
      );
      await Promise.all(running);
      controller.signal.throwIfAborted();
      const values = Object.fromEntries(await Promise.all(results));
      outputs = (graph.single ? values.result : values) as Collected<O>;
    } catch (cause) {
      controller.abort(cause);
      await Promise.allSettled(running);
      const error = controller.signal.reason ?? cause;
      report.status = options.signal?.aborted ? 'CANCELLED' : 'FAILED';
      report.error = message(error);
      throw new WorkflowError(report, error);
    } finally {
      options.signal?.removeEventListener('abort', abort);
      await session.close();
      report.durationMs = Date.now() - started;
      await saveReport(report, options.traceFile);
    }
    return { ...report, outputs };
  }
}

export function workflow<O extends WorkflowOutputs>(
  name: string,
  builder: Builder<Record<string, unknown>, O>,
): Workflow<Record<string, unknown>, O>;
export function workflow<P extends object, O extends WorkflowOutputs>(
  name: string,
  defaults: P,
  builder: Builder<P, O>,
): Workflow<P, O>;
export function workflow<P extends object, O extends WorkflowOutputs>(
  name: string,
  defaults: P | Builder<P, O>,
  builder?: Builder<P, O>,
) {
  if (builder) return new Workflow(name, defaults as P, builder);
  if (typeof defaults !== 'function') throw new TypeError('Provide a workflow builder');
  return new Workflow(name, {} as P, defaults as Builder<P, O>);
}

export function isWorkflowError(error: unknown): error is WorkflowError {
  return error instanceof WorkflowError;
}
