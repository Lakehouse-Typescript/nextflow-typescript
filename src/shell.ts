import { spawn } from 'node:child_process';
import { open, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { FileRef } from './files.js';

export type ShellValue = string | number | boolean | bigint | FileRef | readonly ShellValue[];

export function quote(value: ShellValue): string {
  if (Array.isArray(value)) return value.map(quote).join(' ');
  const word = value instanceof FileRef ? value.path : String(value);
  if (word.includes('\0')) throw new TypeError('Shell arguments cannot contain NUL');
  return "'" + word.replaceAll("'", "'\\''") + "'";
}

export function shell(strings: TemplateStringsArray, ...values: ShellValue[]): string {
  return values.reduce<string>(
    (script, value, i) => script + quote(value) + strings[i + 1]!,
    strings[0]!,
  );
}

export class CommandError extends Error {
  readonly exitCode: number;
  readonly stderr: string;
  constructor(exitCode: number, stderr: string) {
    super(
      'Command exited with status ' +
        exitCode +
        (stderr ? '\n' + stderr.trimEnd().slice(-4096) : ''),
    );
    this.name = 'CommandError';
    this.exitCode = exitCode;
    this.stderr = stderr;
  }
}

export interface CommandResult {
  stdout: string;
  stderr: string;
  exitCode: number;
}

export async function runShell(
  dir: string,
  script: string,
  signal: AbortSignal,
  env?: Record<string, string>,
  stdin?: string,
): Promise<CommandResult> {
  if (typeof script !== 'string' || !script.trim())
    throw new TypeError('Expected a nonempty Bash script');
  const scriptPath = join(dir, '.command.sh');
  await writeFile(scriptPath, script + '\n');
  const out = join(dir, '.command.out');
  const err = join(dir, '.command.err');
  const stdout = await open(out, 'w');
  try {
    const stderr = await open(err, 'w');
    try {
      signal.throwIfAborted();
      const exitCode = await new Promise<number>((resolve, reject) => {
        const child = spawn('bash', ['-e', '-u', '-o', 'pipefail', scriptPath], {
          cwd: dir,
          stdio: ['pipe', stdout.fd, stderr.fd],
          env: { ...process.env, ...env },
          detached: true,
        });
        let timer: NodeJS.Timeout | undefined;
        const kill = (sig: NodeJS.Signals) => {
          if (!child.pid) return;
          try {
            process.kill(-child.pid, sig);
          } catch (error) {
            if ((error as NodeJS.ErrnoException).code !== 'ESRCH') child.kill(sig);
          }
        };
        const stop = () => {
          kill('SIGTERM');
          timer = setTimeout(() => kill('SIGKILL'), 500);
          timer.unref();
        };
        signal.addEventListener('abort', stop, { once: true });
        child.once('error', reject);
        child.once('close', (code, sig) => {
          signal.removeEventListener('abort', stop);
          if (timer) {
            clearTimeout(timer);
            kill('SIGKILL');
          }
          resolve(code ?? (sig === 'SIGKILL' ? 137 : 143));
        });
        child.stdin!.on('error', (error) => {
          if ((error as NodeJS.ErrnoException).code !== 'EPIPE') reject(error);
        });
        child.stdin!.end(stdin);
      });
      await writeFile(join(dir, '.exitcode'), String(exitCode) + '\n');
      signal.throwIfAborted();
      const errText = await readFile(err, 'utf8');
      if (exitCode !== 0) throw new CommandError(exitCode, errText);
      return { stdout: await readFile(out, 'utf8'), stderr: errText, exitCode };
    } finally {
      await stderr.close();
    }
  } finally {
    await stdout.close();
  }
}

export function isCommandError(error: unknown): error is CommandError {
  return error instanceof CommandError;
}
