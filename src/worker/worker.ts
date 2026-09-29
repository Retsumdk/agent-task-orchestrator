import {
  TaskDefinition,
  TaskResult,
  TaskContext,
  TaskLogger,
  TaskStatus,
  calculateRetryDelay,
  DEFAULT_RETRY_POLICY,
  RetryPolicy,
  WorkerMetrics,
} from '../types/task.js';

export interface WorkerConfig {
  workerId: string;
  timeout: number;
  heartbeatInterval: number;
  retryPolicy: RetryPolicy;
}

const DEFAULT_CONFIG: Omit<WorkerConfig, 'workerId'> = {
  timeout: 60000,
  heartbeatInterval: 5000,
  retryPolicy: DEFAULT_RETRY_POLICY,
};

export class Worker {
  private readonly config: WorkerConfig;
  private currentTaskId?: string;
  private abortController?: AbortController;
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private readonly taskHandlers: Map<string, TaskDefinition> = new Map();

  constructor(config: Partial<WorkerConfig> & { workerId: string }) {
    this.config = { ...DEFAULT_CONFIG, ...config };
  }

  registerTask<T = unknown>(task: TaskDefinition<T>): void {
    this.taskHandlers.set(task.id, task as TaskDefinition);
  }

  async executeTask<T = unknown>(
    task: TaskDefinition<T>,
    inputs: Record<string, unknown>,
    dependencies: Map<string, TaskResult>,
    logger: TaskLogger
  ): Promise<TaskResult<T>> {
    if (this.currentTaskId) {
      throw new Error(`Worker ${this.config.workerId} is already executing task ${this.currentTaskId}`);
    }

    this.currentTaskId = task.id;
    this.abortController = new AbortController();

    const startTime = Date.now();
    const timeoutMs = task.timeout || this.config.timeout;

    const timeoutPromise = new Promise<never>((_, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`Task ${task.id} timed out after ${timeoutMs}ms`));
      }, timeoutMs);
      this.abortController!.signal.addEventListener('abort', () => clearTimeout(timer));
    });

    let retryCount = 0;
    let lastError: Error | undefined;

    while (retryCount <= task.maxRetries) {
      try {
        logger.info(`Executing task ${task.id}`, {
          workerId: this.config.workerId,
          attempt: retryCount + 1,
          maxRetries: task.maxRetries,
        });

        const context: TaskContext<T> = {
          taskId: task.id,
          inputs,
          dependencies,
          metadata: { ...task.metadata },
          signal: this.abortController.signal,
          logger,
        };

        this.startHeartbeat(task.id, logger);

        const result = await Promise.race([
          task.handler(context as TaskContext<unknown>),
          timeoutPromise,
        ]);

        this.stopHeartbeat();
        this.currentTaskId = undefined;
        this.abortController = undefined;

        return {
          taskId: task.id,
          status: 'completed',
          output: result.output as T,
          startedAt: startTime,
          completedAt: Date.now(),
          retryCount,
          metadata: result.metadata,
        };
      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));
        retryCount++;

        if (retryCount > task.maxRetries) {
          logger.error(`Task ${task.id} failed after ${retryCount} attempts`, {
            workerId: this.config.workerId,
            error: lastError.message,
          });

          this.stopHeartbeat();
          this.currentTaskId = undefined;
          this.abortController = undefined;

          return {
            taskId: task.id,
            status: 'failed',
            error: lastError.message,
            startedAt: startTime,
            completedAt: Date.now(),
            retryCount: retryCount - 1,
          };
        }

        const delay = calculateRetryDelay(retryCount - 1, this.config.retryPolicy);
        logger.warn(`Task ${task.id} failed, retrying in ${delay}ms`, {
          workerId: this.config.workerId,
          attempt: retryCount,
          error: lastError.message,
        });

        await this.sleep(delay);
      }
    }

    this.stopHeartbeat();
    this.currentTaskId = undefined;
    this.abortController = undefined;

    return {
      taskId: task.id,
      status: 'failed',
      error: lastError?.message || 'Unknown error',
      startedAt: startTime,
      completedAt: Date.now(),
      retryCount: retryCount - 1,
    };
  }

  private startHeartbeat(taskId: string, logger: TaskLogger): void {
    this.heartbeatTimer = setInterval(() => {
      logger.debug(`Heartbeat for task ${taskId}`, {
        workerId: this.config.workerId,
        taskId,
      });
    }, this.config.heartbeatInterval);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
  }

  cancel(): boolean {
    if (this.abortController) {
      this.abortController.abort();
      this.stopHeartbeat();
      this.currentTaskId = undefined;
      this.abortController = undefined;
      return true;
    }
    return false;
  }

  isBusy(): boolean {
    return this.currentTaskId !== undefined;
  }

  getCurrentTaskId(): string | undefined {
    return this.currentTaskId;
  }

  getMetrics(): WorkerMetrics {
    return {
      workerId: this.config.workerId,
      tasksProcessed: 0,
      tasksSucceeded: 0,
      tasksFailed: 0,
      currentTask: this.currentTaskId,
      startedAt: Date.now(),
      lastHeartbeat: Date.now(),
    };
  }

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }
}

export class WorkerPool {
  private workers: Worker[] = [];
  private availableWorkers: Worker[] = [];
  private busyWorkers: Map<string, Worker> = new Map();
  private readonly minWorkers: number;
  private readonly maxWorkers: number;

  constructor(minWorkers: number = 1, maxWorkers: number = 10) {
    this.minWorkers = minWorkers;
    this.maxWorkers = maxWorkers;
    this.initialize();
  }

  private initialize(): void {
    for (let i = 0; i < this.minWorkers; i++) {
      this.addWorker(`worker-${i}`);
    }
  }

  private addWorker(workerId: string): Worker {
    const worker = new Worker({ workerId });
    this.workers.push(worker);
    this.availableWorkers.push(worker);
    return worker;
  }

  private removeWorker(workerId: string): boolean {
    const index = this.workers.findIndex(w => w.getMetrics().workerId === workerId);
    if (index === -1) return false;

    const worker = this.workers[index];
    if (worker.isBusy()) {
      return false;
    }

    this.workers.splice(index, 1);
    const availIndex = this.availableWorkers.indexOf(worker);
    if (availIndex !== -1) {
      this.availableWorkers.splice(availIndex, 1);
    }
    return true;
  }

  async executeTask<T = unknown>(
    task: TaskDefinition<T>,
    inputs: Record<string, unknown>,
    dependencies: Map<string, TaskResult>,
    logger: TaskLogger
  ): Promise<TaskResult<T>> {
    if (this.availableWorkers.length === 0) {
      if (this.workers.length < this.maxWorkers) {
        const newWorker = this.addWorker(`worker-${this.workers.length}`);
        this.availableWorkers.push(newWorker);
      } else {
        await this.waitForAvailableWorker();
      }
    }

    const worker = this.availableWorkers.shift()!;
    this.busyWorkers.set(worker.getMetrics().workerId, worker);

    try {
      const result = await worker.executeTask(task, inputs, dependencies, logger);
      return result;
    } finally {
      this.busyWorkers.delete(worker.getMetrics().workerId);
      if (this.workers.length > this.minWorkers || this.workers.length <= this.minWorkers) {
        this.availableWorkers.push(worker);
      } else {
        this.removeWorker(worker.getMetrics().workerId);
      }
    }
  }

  private async waitForAvailableWorker(): Promise<void> {
    return new Promise(resolve => {
      const check = () => {
        if (this.availableWorkers.length > 0) {
          resolve();
        } else {
          setTimeout(check, 100);
        }
      };
      check();
    });
  }

  cancelAll(): void {
    for (const worker of this.busyWorkers.values()) {
      worker.cancel();
    }
  }

  getAvailableCount(): number {
    return this.availableWorkers.length;
  }

  getBusyCount(): number {
    return this.busyWorkers.size;
  }

  getWorkerCount(): number {
    return this.workers.length;
  }

  scaleUp(count: number): void {
    const target = Math.min(this.workers.length + count, this.maxWorkers);
    while (this.workers.length < target) {
      this.addWorker(`worker-${this.workers.length}`);
    }
  }

  scaleDown(count: number): void {
    const target = Math.max(this.workers.length - count, this.minWorkers);
    while (this.workers.length > target) {
      const workerId = this.workers[this.workers.length - 1].getMetrics().workerId;
      this.removeWorker(workerId);
    }
  }
}
