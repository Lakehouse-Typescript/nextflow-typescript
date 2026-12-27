import { positive } from './streams.js';

interface Request {
  cpus: number;
  start: () => void;
  cancel: (reason: unknown) => void;
}

export class Resources {
  private readonly queue: Request[] = [];
  private available: number;
  private active = 0;
  readonly concurrency: number;
  readonly cpus: number;
  private readonly signal: AbortSignal;

  constructor(concurrency: number, cpus: number, signal: AbortSignal) {
    this.concurrency = positive(concurrency, 'concurrency');
    this.cpus = this.available = positive(cpus, 'cpus');
    this.signal = signal;
    signal.addEventListener(
      'abort',
      () => {
        for (const request of this.queue.splice(0)) request.cancel(signal.reason);
      },
      { once: true },
    );
  }

  private dispatch() {
    while (
      this.active < this.concurrency &&
      this.queue.length &&
      this.queue[0]!.cpus <= this.available
    ) {
      const request = this.queue.shift()!;
      this.available -= request.cpus;
      this.active++;
      request.start();
    }
  }

  async use<T>(cpus: number, fn: () => Promise<T>): Promise<T> {
    this.signal.throwIfAborted();
    if (positive(cpus, 'cpus') > this.cpus)
      throw new RangeError('Requested CPUs exceed the run capacity of ' + this.cpus);
    await new Promise<void>((start, cancel) => {
      this.queue.push({ cpus, start, cancel });
      this.dispatch();
    });
    try {
      this.signal.throwIfAborted();
      return await fn();
    } finally {
      this.available += cpus;
      this.active--;
      this.dispatch();
    }
  }
}
