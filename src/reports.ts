import { readdir, readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { atomicWrite } from './files.js';
import type { Plan, RunReport, TaskRecord } from './types.js';

export function trace(report: RunReport): string {
  const fields: (keyof TaskRecord)[] = [
    'process',
    'index',
    'tag',
    'status',
    'attempt',
    'cpus',
    'hash',
    'startedAt',
    'durationMs',
    'exitCode',
    'workDir',
    'error',
  ];
  const rows = report.tasks.map((task) =>
    fields.map((field) => String(task[field] ?? '').replace(/[\r\n\t]/g, ' ')).join('\t'),
  );
  return [fields.join('\t'), ...rows].join('\n') + '\n';
}

function historyPath(root: string) {
  return resolve(root, '.nextflow-ts', 'runs');
}

export async function saveReport(report: RunReport, traceFile?: string) {
  await atomicWrite(
    join(historyPath(report.workDir), report.id + '.json'),
    JSON.stringify(report, null, 2) + '\n',
  );
  if (traceFile) await atomicWrite(traceFile, trace(report));
}

export async function history(workDir = 'work'): Promise<RunReport[]> {
  const dir = historyPath(workDir);
  let entries: string[];
  try {
    entries = await readdir(dir);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return [];
    throw error;
  }
  const runs: RunReport[] = [];
  for (const entry of entries) {
    if (entry.endsWith('.json'))
      runs.push(JSON.parse(await readFile(join(dir, entry), 'utf8')) as RunReport);
  }
  return runs.sort((a, b) => b.startedAt.localeCompare(a.startedAt));
}

export function mermaid(plan: Plan): string {
  const lines = ['flowchart LR'];
  const names = new Map(plan.processes.map(({ name }, i) => [name, 'p' + i]));
  for (const node of plan.processes) {
    const id = names.get(node.name)!;
    lines.push('  ' + id + '["' + node.name + '"]');
    for (const input of node.needs) lines.push('  ' + names.get(input) + ' --> ' + id);
  }
  let index = 0;
  for (const [name, inputs] of Object.entries(plan.outputs)) {
    const id = 'out' + index++;
    lines.push('  ' + id + '(["' + name.replace(/[^a-zA-Z0-9_. -]/g, '_') + '"])');
    for (const source of inputs) lines.push('  ' + names.get(source) + ' --> ' + id);
  }
  return lines.join('\n');
}
