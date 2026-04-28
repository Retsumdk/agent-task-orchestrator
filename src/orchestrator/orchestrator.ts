import {
  WorkflowDefinition,
  WorkflowResult,
  WorkflowStatus,
  TaskDefinition,
  TaskResult,
  TaskStatus,
  TaskContext,
  OrchestratorMetrics,
  PRIORITY_WEIGHTS,
} from '../types/task.js';
import { TaskScheduler } from '../graph/dependency-graph.js';
import { TaskQueue } from '../queue/priority-queue.js';
import { WorkerPool } from '../worker/worker.js';

interface WorkflowState {
  workflowId: string;
  status: WorkflowStatus;
  tasks: Map<string, TaskStatus>;
  results: Map<string, TaskResult>;
  completedTasks: Set<string>;
  failedTasks: Set<string>;
  cancelledTasks: Set<string>;
  runningTasks: Map<string, string>();
  startedAt: number;
  completedAt?: number;
}

function createDefaultLogger() {
  return {
    debug: (msg: string, meta?: Record<string, unknown>) => console.debug(`[DEBUG] ${msg}`, meta || {}),
    info: (msg: string, meta?: Record<string, unknown>) => console.info(`[INFO] ${msg}`, meta || {}),
    warn: (msg: string, meta?: Record<string, unknown>) => console.warn(`[WARN] ${msg}`, meta || {}),
    error: (msg: string, meta?: Record<string, unknown>) => console.error(`[ERROR] ${msg}`, meta || {}),
  };
}

export class WorkflowValidationError extends Error {
  constructor(message: string, public readonly errors: string[]) {
    super(message);
    this.name = 'WorkflowValidationError';
  }
}

export class WorkflowExecutionError extends Error {
  constructor(message: string, public readonly workflowId: string, public readonly taskId?: string) {
    super(message);
    this.name = 'WorkflowExecutionError';
  }
}

export class TaskOrchestrator {
  private workflows: Map<string, WorkflowState> = new Map();
  private scheduler: TaskScheduler;
  private queue: TaskQueue;
  private workerPool: WorkerPool;
  private maxConcurrency: number;
  private running: boolean = false;
  private executionLoop?: ReturnType<typeof setInterval>;
  private readonly logger;

  constructor(maxConcurrency: number = 10, minWorkers: number = 1, maxWorkers: number = 20) {
    this.scheduler = new TaskScheduler();
    this.queue = new TaskQueue(maxConcurrency);
    this.workerPool = new WorkerPool(minWorkers, maxWorkers);
    this.maxConcurrency = maxConcurrency;
    this.logger = createDefaultLogger();
  }

  registerWorkflow(workflow: WorkflowDefinition): void {
    const validation = this.validateWorkflow(workflow);
    if (!validation.valid) {
      throw new WorkflowValidationError(
        `Workflow ${workflow.id} is invalid`,
        validation.errors
      );
    }

    for (const task of workflow.tasks) {
      this.scheduler.addTask(task);
      this.queue.addTask(task, this.scheduler.getTaskDepth(task.id));
    }
  }

  private validateWorkflow(workflow: WorkflowDefinition): { valid: boolean; errors: string[] } {
    const errors: string[] = [];

    if (!workflow.id) {
      errors.push('Workflow must have an id');
    }

    if (!workflow.tasks || workflow.tasks.length === 0) {
      errors.push('Workflow must have at least one task');
    }

    const taskIds = new Set<string>();
    for (const task of workflow.tasks) {
      if (!task.id) {
        errors.push('All tasks must have an id');
        continue;
      }
      if (taskIds.has(task.id)) {
        errors.push(`Duplicate task id: ${task.id}`);
      }
      taskIds.add(task.id);

      if (!task.handler) {
        errors.push(`Task ${task.id} must have a handler`);
      }

      if (task.maxRetries < 0) {
        errors.push(`Task ${task.id} maxRetries must be non-negative`);
      }

      if (task.timeout <= 0) {
        errors.push(`Task ${task.id} timeout must be positive`);
      }

      if (task.dependencies) {
        for (const dep of task.dependencies) {
          if (!taskIds.has(dep.taskId)) {
            errors.push(`Task ${task.id} depends on unknown task ${dep.taskId}`);
          }
        }
      }
    }

    const schedulerValidation = this.scheduler.validate();
    if (!schedulerValidation.valid) {
      errors.push(...schedulerValidation.errors);
    }

    return { valid: errors.length === 0, errors };
  }

  async executeWorkflow(workflowId: string): Promise<WorkflowResult> {
    const state = this.workflows.get(workflowId);
    if (!state) {
      throw new WorkflowExecutionError(`Workflow ${workflowId} not found`, workflowId);
    }

    if (state.status !== 'pending') {
      throw new WorkflowExecutionError(
        `Workflow ${workflowId} is already ${state.status}`,
        workflowId
      );
    }

    state.status = 'running';
    state.startedAt = Date.now();

    this.logger.info(`Starting workflow ${workflowId}`);

    try {
      await this.executeWorkflowLoop(workflowId);
      return this.buildWorkflowResult(workflowId);
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      this.logger.error(`Workflow ${workflowId} failed: ${errorMessage}`);
      state.status = 'failed';
      state.completedAt = Date.now();
      return this.buildWorkflowResult(workflowId, errorMessage);
    }
  }

  private async executeWorkflowLoop(workflowId: string): Promise<void> {
    while (true) {
      const state = this.workflows.get(workflowId);
      if (!state) break;

      if (state.status === 'cancelled' || state.status === 'failed' || state.status === 'completed') {
        break;
      }

      const hasProgress = await this.processAvailableTasks(workflowId);

      const allDone = this.checkWorkflowCompletion(workflowId);
      if (allDone) {
        break;
      }

      if (!hasProgress && !allDone) {
        await this.sleep(100);
      }
    }
  }

  private async processAvailableTasks(workflowId: string): Promise<boolean> {
    const state = this.workflows.get(workflowId);
    if (!state) return false;

    const completedTasks = new Set(state.completedTasks);
    const runningTasks = new Set(state.runningTasks.keys());
    const failedTasks = new Set(state.failedTasks);

    const availableSlots = this.queue.getAvailableSlots();
    if (availableSlots === 0) {
      return false;
    }

    const readyTaskIds = this.scheduler.getReadyTasks(completedTasks, runningTasks, failedTasks);

    if (readyTaskIds.length === 0) {
      return false;
    }

    const slots = Math.min(availableSlots, readyTaskIds.length);
    let processed = false;

    for (let i = 0; i < slots; i++) {
      const taskId = readyTaskIds[i];
      const task = this.queue.getTask(taskId);

      if (!task) continue;

      const dependencies = new Map<string, TaskResult>();
      for (const [depId, result] of state.results) {
        if (completedTasks.has(depId)) {
          dependencies.set(depId, result);
        }
      }

      state.tasks.set(taskId, 'queued');
      state.runningTasks.set(taskId, taskId);
      this.queue.completeTask(taskId);

      this.executeTaskAsync(workflowId, task, dependencies);

      processed = true;
    }

    return processed;
  }

  private async executeTaskAsync(
    workflowId: string,
    task: TaskDefinition,
    dependencies: Map<string, TaskResult>
  ): Promise<void> {
    const state = this.workflows.get(workflowId);
    if (!state) return;

    try {
      const result = await this.workerPool.executeTask(
        task,
        {},
        dependencies,
        this.logger
      );

      state.results.set(task.id, result);

      if (result.status === 'completed') {
        state.completedTasks.add(task.id);
        state.tasks.set(task.id, 'completed');
      } else if (result.status === 'failed') {
        state.failedTasks.add(task.id);
        state.tasks.set(task.id, 'failed');
      }

      state.runningTasks.delete(task.id);
      this.queue.completeTask(task.id);

      this.logger.info(`Task ${task.id} ${result.status}`, {
        workflowId,
        taskId: task.id,
        duration: result.completedAt && result.startedAt
          ? result.completedAt - result.startedAt
          : undefined,
      });

      const workflow = this.checkWorkflowCompletion(workflowId);
      if (workflow) {
        this.finalizeWorkflow(workflowId);
      }
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      this.logger.error(`Task ${task.id} execution failed`, {
        workflowId,
        taskId: task.id,
        error: errorMessage,
      });

      state.failedTasks.add(task.id);
      state.tasks.set(task.id, 'failed');
      state.runningTasks.delete(task.id);
      this.queue.failTask(task.id);
    }
  }

  private checkWorkflowCompletion(workflowId: string): boolean {
    const state = this.workflows.get(workflowId);
    if (!state) return true;

    if (state.runningTasks.size > 0) {
      return false;
    }

    const pendingOrRunning = Array.from(state.tasks.values()).some(
      status => status === 'pending' || status === 'queued' || status === 'running'
    );

    if (pendingOrRunning) {
      return false;
    }

    if (state.failedTasks.size > 0) {
      return false;
    }

    return true;
  }

  private finalizeWorkflow(workflowId: string): void {
    const state = this.workflows.get(workflowId);
    if (!state) return;

    if (state.failedTasks.size > 0) {
      state.status = 'failed';
    } else {
      state.status = 'completed';
    }

    state.completedAt = Date.now();
    this.logger.info(`Workflow ${workflowId} ${state.status}`, {
      workflowId,
      completedTasks: state.completedTasks.size,
      failedTasks: state.failedTasks.size,
      duration: state.completedAt - state.startedAt,
    });
  }

  private buildWorkflowResult(workflowId: string, error?: string): WorkflowResult {
    const state = this.workflows.get(workflowId);

    if (!state) {
      return {
        workflowId,
        status: 'failed',
        completedTasks: [],
        failedTasks: [],
        cancelledTasks: [],
        startedAt: Date.now(),
        completedAt: Date.now(),
        error: 'Workflow state not found',
      };
    }

    return {
      workflowId,
      status: state.status,
      completedTasks: Array.from(state.completedTasks),
      failedTasks: Array.from(state.failedTasks),
      cancelledTasks: Array.from(state.cancelledTasks),
      startedAt: state.startedAt,
      completedAt: state.completedAt || Date.now(),
      totalDuration: state.completedAt
        ? state.completedAt - state.startedAt
        : Date.now() - state.startedAt,
      error,
    };
  }

  createWorkflow(workflow: WorkflowDefinition): string {
    this.registerWorkflow(workflow);

    const state: WorkflowState = {
      workflowId: workflow.id,
      status: 'pending',
      tasks: new Map(),
      results: new Map(),
      completedTasks: new Set(),
      failedTasks: new Set(),
      cancelledTasks: new Set(),
      runningTasks: new Map(),
      startedAt: Date.now(),
    };

    for (const task of workflow.tasks) {
      state.tasks.set(task.id, 'pending');
    }

    this.workflows.set(workflow.id, state);
    return workflow.id;
  }

  cancelWorkflow(workflowId: string): boolean {
    const state = this.workflows.get(workflowId);
    if (!state) {
      return false;
    }

    if (state.status === 'completed' || state.status === 'failed' || state.status === 'cancelled') {
      return false;
    }

    for (const [taskId, _] of state.runningTasks) {
      state.runningTasks.delete(taskId);
      this.queue.failTask(taskId);
    }

    for (const [taskId, status] of state.tasks) {
      if (status === 'pending' || status === 'queued') {
        state.cancelledTasks.add(taskId);
        state.tasks.set(taskId, 'cancelled');
      }
    }

    state.status = 'cancelled';
    state.completedAt = Date.now();

    this.logger.info(`Workflow ${workflowId} cancelled`);
    return true;
  }

  getWorkflowStatus(workflowId: string): WorkflowResult | null {
    const state = this.workflows.get(workflowId);
    if (!state) {
      return null;
    }
    return this.buildWorkflowResult(workflowId);
  }

  getTaskResult(workflowId: string, taskId: string): TaskResult | null {
    const state = this.workflows.get(workflowId);
    if (!state) {
      return null;
    }
    return state.results.get(taskId) || null;
  }

  getMetrics(): OrchestratorMetrics {
    let totalTasks = 0;
    let pendingTasks = 0;
    let runningTasks = 0;
    let completedTasks = 0;
    let failedTasks = 0;
    let totalDuration = 0;
    let completedCount = 0;

    for (const state of this.workflows.values()) {
      totalTasks += state.tasks.size;

      for (const [taskId, status] of state.tasks) {
        switch (status) {
          case 'pending':
            pendingTasks++;
            break;
          case 'queued':
          case 'running':
            runningTasks++;
            break;
          case 'completed':
            completedTasks++;
            break;
          case 'failed':
            failedTasks++;
            break;
        }
      }

      if (state.completedAt) {
        totalDuration += state.completedAt - state.startedAt;
        completedCount++;
      }
    }

    return {
      totalWorkflows: this.workflows.size,
      activeWorkflows: Array.from(this.workflows.values()).filter(
        s => s.status === 'running'
      ).length,
      completedWorkflows: Array.from(this.workflows.values()).filter(
        s => s.status === 'completed'
      ).length,
      failedWorkflows: Array.from(this.workflows.values()).filter(
        s => s.status === 'failed'
      ).length,
      totalTasks,
      pendingTasks,
      runningTasks,
      completedTasks,
      failedTasks,
      averageTaskDuration: completedCount > 0 ? totalDuration / completedCount : 0,
      workerCount: this.workerPool.getWorkerCount(),
    };
  }

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  clear(): void {
    this.workflows.clear();
    this.scheduler = new TaskScheduler();
    this.queue.clear();
    this.logger.info('Orchestrator cleared');
  }

  getWorkflowIds(): string[] {
    return Array.from(this.workflows.keys());
  }

  getActiveWorkflowCount(): number {
    return Array.from(this.workflows.values()).filter(
      s => s.status === 'running'
    ).length;
  }
}

export function createTaskHandler<T>(
  handlerFn: (inputs: Record<string, unknown>, ctx: TaskContext<T>) => Promise<T>
) {
  return async (ctx: TaskContext<T>): Promise<TaskResult<T>> => {
    const startTime = Date.now();
    try {
      const output = await handlerFn(ctx.inputs, ctx);
      return {
        taskId: ctx.taskId,
        status: 'completed',
        output,
        startedAt: startTime,
        completedAt: Date.now(),
        retryCount: 0,
      };
    } catch (error) {
      return {
        taskId: ctx.taskId,
        status: 'failed',
        error: error instanceof Error ? error.message : String(error),
        startedAt: startTime,
        completedAt: Date.now(),
        retryCount: 0,
      };
    }
  };
}

export function createWorkflowFromTasks(
  workflowId: string,
  name: string,
  tasks: TaskDefinition[],
  options?: {
    maxConcurrency?: number;
    failureMode?: 'fail-fast' | 'fail-all' | 'continue';
  }
): WorkflowDefinition {
  return {
    id: workflowId,
    name,
    tasks,
    maxConcurrency: options?.maxConcurrency || 10,
    failureMode: options?.failureMode || 'continue',
  };
}
