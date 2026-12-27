import type { Channel } from './channel.js';
import type { FileRef } from './files.js';
import type { CommandResult } from './shell.js';
import type { Awaitable } from './streams.js';

export interface TaskContext<T> {
  readonly input: T;
  readonly name: string;
  readonly attempt: number;
  readonly cpus: number;
  readonly workDir: string;
  readonly signal: AbortSignal;
  output(path: string): FileRef;
  outputs(pattern: string, options?: { optional?: boolean }): Promise<FileRef[]>;
}

export interface Directives<T, R> {
  when?: (input: T) => Awaitable<boolean>;
  tag?: string | ((input: T) => string);
  maxForks?: number;
  cpus?: number;
  fair?: boolean;
  errorStrategy?: 'retry' | 'ignore' | 'terminate';
  maxRetries?: number;
  timeoutMs?: number;
  cache?: boolean;
  cacheKey?: unknown;
  publishDir?: string | ((input: T) => string);
  stub?: (task: TaskContext<T>) => Awaitable<R>;
}

interface ScriptBody<T> {
  script: string | ((task: TaskContext<T>) => Awaitable<string>);
  stdin?: string | ((task: TaskContext<T>) => Awaitable<string>);
  env?: Record<string, string>;
  run?: never;
}

export type Script<T, R> = ScriptBody<T> &
  (
    | { output: (task: TaskContext<T> & CommandResult) => Awaitable<R> }
    | (string extends R ? { output?: never } : never)
  );

export interface Native<T, R> {
  run: (task: TaskContext<T>) => Awaitable<R>;
  script?: never;
  stdin?: never;
  env?: never;
  output?: never;
}

export type ProcessOptions<T, R = string> = Directives<T, R> & (Native<T, R> | Script<T, R>);

export interface Process {
  <T, R = string>(
    name: string,
    input: Channel<T> | T,
    options: ProcessOptions<T, R>,
  ): Channel<Exclude<R, void>>;
}

export interface PlanNode {
  name: string;
  needs: string[];
  executor: 'node' | 'bash';
  cpus: number;
  maxForks?: number;
}

export interface Plan {
  name: string;
  processes: PlanNode[];
  outputs: Record<string, string[]>;
}

export interface WorkflowContext<P> {
  params: Readonly<P>;
  process: Process;
  scope<O extends WorkflowOutputs>(name: string, build: (context: WorkflowContext<P>) => O): O;
}

export type WorkflowOutputs = Channel<unknown> | Record<string, Channel<unknown>> | void;
export type Collected<O> =
  O extends Channel<infer T>
    ? T[]
    : O extends void
      ? Record<string, never>
      : { [K in keyof O]: O[K] extends Channel<infer T> ? T[] : never };

export type TaskStatus =
  'COMPLETED' | 'CACHED' | 'FAILED' | 'RETRY' | 'IGNORED' | 'SKIPPED' | 'CANCELLED';

export interface TaskRecord {
  process: string;
  index: number;
  tag: string;
  hash?: string;
  workDir?: string;
  status: TaskStatus;
  attempt: number;
  cpus: number;
  startedAt: string;
  durationMs: number;
  exitCode?: number;
  error?: string;
}

export interface RunOptions<P = Record<string, unknown>> {
  params?: Partial<P>;
  workDir?: string;
  resume?: boolean;
  stubRun?: boolean;
  concurrency?: number;
  cpus?: number;
  signal?: AbortSignal;
  traceFile?: string;
}

export interface RunReport {
  id: string;
  name: string;
  workDir: string;
  startedAt: string;
  durationMs: number;
  status: 'SUCCESS' | 'FAILED' | 'CANCELLED';
  tasks: TaskRecord[];
  error?: string;
}

export interface RunResult<O> extends RunReport {
  outputs: Collected<O>;
}
