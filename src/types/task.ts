export type TaskStatus = 'pending' | 'queued' | 'running' | 'completed' | 'failed' | 'cancelled' | 'retrying';

export type TaskPriority = 'critical' | 'high' | 'normal' | 'low' | 'background';

export type DependencyStrategy = 'all' | 'any' | 'none';

export interface TaskDependency {
  taskId: string;
  strategy: DependencyStrategy;
  requiredStatus?: TaskStatus[];
}

export interface TaskResult<T = unknown> {
  taskId: string;
  status: TaskStatus;
  output?: T;
  error?: string;
  startedAt?: number;
  completedAt?: number;
  retryCount: number;
  metadata?: Record<string, unknown>;
}

export interface TaskDefinition<T = unknown> {
  id: string;
  name: string;
  priority: TaskPriority;
  handler: TaskHandler<T>;
  dependencies?: TaskDependency[];
  maxRetries: number;
  timeout: number;
  retryDelay: number;
  retryBackoff: 'linear' | 'exponential' | 'fixed';
  metadata?: Record<string, unknown>;
}

export type TaskHandler<T = unknown> = (ctx: TaskContext<T>) => Promise<TaskResult<T>>;

export interface TaskContext<T = unknown> {
  taskId: string;
  inputs: Record<string, unknown>;
  dependencies: Map<string, TaskResult>;
  metadata: Record<string, unknown>;
  signal: AbortSignal;
  logger: TaskLogger;
}

export interface TaskLogger {
  debug(message: string, meta?: Record<string, unknown>): void;
  info(message: string, meta?: Record<string, unknown>): void;
  warn(message: string, meta?: Record<string, unknown>): void;
  error(message: string, meta?: Record<string, unknown>): void;
}

export interface WorkflowDefinition {
  id: string;
  name: string;
  tasks: TaskDefinition[];
  maxConcurrency: number;
  failureMode: 'fail-fast' | 'fail-all' | 'continue';
  onComplete?: WorkflowCallback;
  onFailure?: WorkflowCallback;
}

export type WorkflowStatus = 'pending' | 'running' | 'completed' | 'failed' | 'cancelled';

export interface WorkflowResult {
  workflowId: string;
  status: WorkflowStatus;
  completedTasks: string[];
  failedTasks: string[];
  cancelledTasks: string[];
  startedAt: number;
  completedAt?: number;
  totalDuration?: number;
  error?: string;
}

export type WorkflowCallback = (result: WorkflowResult) => Promise<void> | void;

export interface WorkerMetrics {
  workerId: string;
  tasksProcessed: number;
  tasksSucceeded: number;
  tasksFailed: number;
  currentTask?: string;
  startedAt: number;
  lastHeartbeat: number;
}

export interface OrchestratorMetrics {
  totalWorkflows: number;
  activeWorkflows: number;
  completedWorkflows: number;
  failedWorkflows: number;
  totalTasks: number;
  pendingTasks: number;
  runningTasks: number;
  completedTasks: number;
  failedTasks: number;
  averageTaskDuration: number;
  workerCount: number;
}

export interface RetryPolicy {
  maxRetries: number;
  initialDelay: number;
  maxDelay: number;
  backoffMultiplier: number;
  backoffType: 'linear' | 'exponential' | 'fixed';
  jitter: boolean;
}

export const DEFAULT_RETRY_POLICY: RetryPolicy = {
  maxRetries: 3,
  initialDelay: 1000,
  maxDelay: 30000,
  backoffMultiplier: 2,
  backoffType: 'exponential',
  jitter: true,
};

export const PRIORITY_WEIGHTS: Record<TaskPriority, number> = {
  critical: 1000,
  high: 100,
  normal: 10,
  low: 1,
  background: 0,
};

export function calculateRetryDelay(
  attempt: number,
  policy: RetryPolicy
): number {
  let delay = policy.initialDelay;

  switch (policy.backoffType) {
    case 'linear':
      delay = policy.initialDelay * (1 + attempt * policy.backoffMultiplier);
      break;
    case 'exponential':
      delay = policy.initialDelay * Math.pow(policy.backoffMultiplier, attempt);
      break;
    case 'fixed':
      delay = policy.initialDelay;
      break;
  }

  delay = Math.min(delay, policy.maxDelay);

  if (policy.jitter) {
    const jitterFactor = 0.5 + Math.random() * 0.5;
    delay = delay * jitterFactor;
  }

  return Math.floor(delay);
}
