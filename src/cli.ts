#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { history, mermaid, trace } from './reports.js';
import { message } from './executor.js';
import type { RunOptions } from './types.js';
import { Workflow, WorkflowError } from './workflow.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'nextflow-typescript' ? invokedName : 'nextflow-ts';

const help = `Usage: ${cliName} <command>

  run <module>     Run the default workflow in a trusted ESM module
  plan <module>    Show the process graph as JSON or --mermaid
  log [run-id]     List local runs or show a run's task trace

  -work-dir <dir>             Store attempts, cache and history in this directory
  -resume                     Reuse successful tasks
  -stub-run                   Use process stubs when defined
  -with-trace <path>          Write a TSV trace
  -params-file <path>         Load workflow parameters from JSON
  --concurrency <count>       Limit simultaneous tasks
  --cpus <count>              Set the CPU budget
  --name value, --name=value  Set a workflow parameter
  --name=--literal            Pass a value that looks like an option
  --json                      Print the complete run or history as JSON
  --version                   Print the installed version
  -h, --help                  Show this guide

Example:
  ${cliName} plan ./examples/words.mjs --mermaid`;

function parameter(raw: string) {
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

function numberOption(value: string, name: string) {
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 1) throw new Error(name + ' expects a positive integer');
  return n;
}

async function parse(args: string[], command: string) {
  const options: RunOptions = {};
  const params: Record<string, unknown> = Object.create(null);
  let defaults: Record<string, unknown> = {};
  const positionals: string[] = [];
  let json = false;
  let diagram = false;
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    const split = arg.indexOf('=');
    const option = split < 0 ? arg : arg.slice(0, split);
    const next = args[i + 1];
    const hasValue = split >= 0 || (next !== undefined && !/^-[a-z-]/i.test(next));
    const value = () => (split < 0 ? args[++i]! : arg.slice(split + 1));
    const required = () => {
      const raw = hasValue && value();
      if (!raw) throw new Error('Missing value for ' + option);
      return raw;
    };
    const flag = () => {
      if (split >= 0) throw new Error(option + ' takes no value');
      return true;
    };
    if (option === '--json') json = flag();
    else if (option === '-work-dir' || option === '--work-dir' || option === '-w')
      options.workDir = required();
    else if (!arg.startsWith('-')) positionals.push(arg);
    else if (command === 'log') throw new Error('Unknown log option ' + arg);
    else if (option === '--mermaid' && command === 'plan') diagram = flag();
    else if (option === '-resume' || option === '--resume') options.resume = flag();
    else if (option === '-stub-run' || option === '--stub-run') options.stubRun = flag();
    else if (option === '-with-trace' || option === '--trace') options.traceFile = required();
    else if (option === '--concurrency') options.concurrency = numberOption(required(), option);
    else if (option === '--cpus') options.cpus = numberOption(required(), option);
    else if (option === '-params-file' || option === '--params-file') {
      const parsed = JSON.parse(await readFile(required(), 'utf8'));
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed))
        throw new Error('Expected a JSON object of parameters');
      defaults = parsed;
    } else if (/^--[a-zA-Z_][\w.-]*$/.test(option)) {
      params[option.slice(2)] = hasValue ? parameter(value()) : true;
    } else throw new Error('Unknown option ' + arg);
  }
  if (positionals.length > 1) throw new Error('Unexpected argument ' + positionals[1]);
  options.params = { ...defaults, ...params };
  return { target: positionals[0], json, diagram, options };
}

function print(data: unknown) {
  console.log(
    JSON.stringify(data, (_, value) => (typeof value === 'bigint' ? String(value) : value), 2),
  );
}

async function main(args: string[]) {
  const [command, ...rest] = args;
  if (!command || args.includes('--help') || args.includes('-h') || command === 'help')
    return console.log(help);
  if (command === '--version' || command === '-version' || command === '-v') {
    const manifest = JSON.parse(
      await readFile(new URL('../package.json', import.meta.url), 'utf8'),
    );
    return console.log(manifest.version);
  }
  if (!['run', 'plan', 'log'].includes(command)) {
    throw new Error(`Unknown command ${command}. Run ${cliName} --help for usage.`);
  }
  const { options, json, diagram, target } = await parse(rest, command);
  if (command === 'log') {
    const runs = await history(options.workDir);
    if (target) {
      const match = runs.find((run) => run.id === target);
      if (!match) throw new Error('Unknown run ' + target);
      return json ? print(match) : process.stdout.write(trace(match));
    }
    if (json) return print(runs);
    console.log('STARTED\tID\tWORKFLOW\tSTATUS\tATTEMPTS');
    for (const run of runs)
      console.log([run.startedAt, run.id, run.name, run.status, run.tasks.length].join('\t'));
    return;
  }
  if (!target) throw new Error('Expected a workflow module after ' + command);
  if (target.endsWith('.nf'))
    throw new Error('Use a TypeScript or JavaScript module that default-exports a workflow');
  if (/\.m?ts$/.test(target) && !process.features.typescript) {
    const child = spawnSync(
      process.execPath,
      ['--experimental-strip-types', ...process.argv.slice(1)],
      { stdio: 'inherit' },
    );
    if (child.error) throw child.error;
    process.exitCode = child.status ?? 1;
    return;
  }
  const { default: flow } = await import(pathToFileURL(resolve(target)).href);
  if (!(flow instanceof Workflow))
    throw new Error('Expected a default export created by workflow()');
  if (command === 'plan') {
    const plan = flow.plan(options.params);
    return diagram ? console.log(mermaid(plan)) : print(plan);
  }
  const controller = new AbortController();
  const stop = () => controller.abort(new Error('Run interrupted'));
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  try {
    const result = await flow.run({ ...options, signal: controller.signal });
    if (json) print(result);
    else {
      const hits = result.tasks.filter((task) => task.status === 'CACHED').length;
      console.error(
        result.name +
          ' ' +
          result.id +
          ' ' +
          result.status +
          ' (' +
          result.tasks.length +
          ' attempts, ' +
          hits +
          ' cached)',
      );
      print(result.outputs);
    }
  } finally {
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
  }
}

main(process.argv.slice(2)).catch((error) => {
  if (error instanceof WorkflowError) {
    console.error(error.report.name + ' ' + error.report.id + ' ' + error.report.status);
    if (process.argv.includes('--json')) print(error.report);
  }
  console.error(message(error));
  process.exitCode =
    error instanceof WorkflowError && error.report.status === 'CANCELLED' ? 130 : 1;
});
