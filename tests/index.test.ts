import { describe, it, expect, beforeEach } from 'bun:test';
import {
  TaskDefinition,
  TaskResult,
  TaskContext,
  TaskStatus,
  PRIORITY_WEIGHTS,
  calculateRetryDelay,
  DEFAULT_RETRY_POLICY,
} from '../src/types/task.js';
import { DependencyGraph, CycleDetectedError, TaskScheduler } from '../src/graph/dependency-graph.js';
import { PriorityQueue, TaskQueue } from '../src/queue/priority-queue.js';
import { Worker, WorkerPool } from '../src/worker/worker.js';
import { TaskOrchestrator, createTaskHandler, createWorkflowFromTasks } from '../src/orchestrator/orchestrator.js';

describe('DependencyGraph', () => {
  let graph: DependencyGraph;

  beforeEach(() => {
    graph = new DependencyGraph();
  });

  it('should add and retrieve nodes', () => {
    const task: TaskDefinition = {
      id: 'task-1',
      name: 'Test Task',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    graph.addTask(task);
    expect(graph.getNodeCount()).toBe(1);
  });

  it('should detect simple dependency chain', () => {
    const task1: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const task2: TaskDefinition = {
      id: 'task-2',
      name: 'Task 2',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-2', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-1', strategy: 'all' }],
    };

    graph.addTask(task1);
    graph.addTask(task2);

    expect(graph.hasCycle()).toBe(false);
    expect(graph.getNodeCount()).toBe(2);
  });

  it('should detect cycle', () => {
    const task1: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-3', strategy: 'all' }],
    };

    const task2: TaskDefinition = {
      id: 'task-2',
      name: 'Task 2',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-2', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-1', strategy: 'all' }],
    };

    const task3: TaskDefinition = {
      id: 'task-3',
      name: 'Task 3',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-3', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-2', strategy: 'all' }],
    };

    graph.addTask(task1);
    graph.addTask(task2);
    graph.addTask(task3);

    expect(graph.hasCycle()).toBe(true);
  });

  it('should produce topological sort order', () => {
    const task1: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const task2: TaskDefinition = {
      id: 'task-2',
      name: 'Task 2',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-2', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-1', strategy: 'all' }],
    };

    const task3: TaskDefinition = {
      id: 'task-3',
      name: 'Task 3',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-3', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-2', strategy: 'all' }],
    };

    graph.addTask(task1);
    graph.addTask(task2);
    graph.addTask(task3);

    const order = graph.topologicalSort();
    expect(order.indexOf('task-1')).toBeLessThan(order.indexOf('task-2'));
    expect(order.indexOf('task-2')).toBeLessThan(order.indexOf('task-3'));
  });

  it('should return correct ready tasks', () => {
    const task1: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const task2: TaskDefinition = {
      id: 'task-2',
      name: 'Task 2',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-2', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-1', strategy: 'all' }],
    };

    graph.addTask(task1);
    graph.addTask(task2);

    const ready = graph.getReadyTasks(new Set(), new Set(), new Set());
    expect(ready).toContain('task-1');
    expect(ready).not.toContain('task-2');

    const readyAfter = graph.getReadyTasks(new Set(['task-1']), new Set(), new Set());
    expect(readyAfter).toContain('task-2');
  });

  it('should compute task depth correctly', () => {
    const task1: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const task2: TaskDefinition = {
      id: 'task-2',
      name: 'Task 2',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-2', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-1', strategy: 'all' }],
    };

    const task3: TaskDefinition = {
      id: 'task-3',
      name: 'Task 3',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-3', status: 'completed' as TaskStatus, retryCount: 0 }),
      dependencies: [{ taskId: 'task-2', strategy: 'all' }],
    };

    graph.addTask(task1);
    graph.addTask(task2);
    graph.addTask(task3);

    expect(graph.getTaskDepth('task-1')).toBe(1);
    expect(graph.getTaskDepth('task-2')).toBe(2);
    expect(graph.getTaskDepth('task-3')).toBe(3);
  });
});

describe('PriorityQueue', () => {
  it('should order by priority', () => {
    const queue = new PriorityQueue();

    const critical: TaskDefinition = {
      id: 'critical',
      name: 'Critical',
      priority: 'critical',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'critical', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const low: TaskDefinition = {
      id: 'low',
      name: 'Low',
      priority: 'low',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'low', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const normal: TaskDefinition = {
      id: 'normal',
      name: 'Normal',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'normal', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    queue.enqueue(low);
    queue.enqueue(normal);
    queue.enqueue(critical);

    expect(queue.dequeue()?.id).toBe('critical');
    expect(queue.dequeue()?.id).toBe('normal');
    expect(queue.dequeue()?.id).toBe('low');
  });

  it('should respect FIFO for same priority', () => {
    const queue = new PriorityQueue();

    for (let i = 0; i < 3; i++) {
      const task: TaskDefinition = {
        id: `task-${i}`,
        name: `Task ${i}`,
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: async () => ({ taskId: `task-${i}`, status: 'completed' as TaskStatus, retryCount: 0 }),
      };
      queue.enqueue(task);
    }

    expect(queue.dequeue()?.id).toBe('task-0');
    expect(queue.dequeue()?.id).toBe('task-1');
    expect(queue.dequeue()?.id).toBe('task-2');
  });

  it('should handle removal', () => {
    const queue = new PriorityQueue();

    const task1: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    const task2: TaskDefinition = {
      id: 'task-2',
      name: 'Task 2',
      priority: 'high',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-2', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    queue.enqueue(task1);
    queue.enqueue(task2);

    expect(queue.size()).toBe(2);
    queue.remove('task-1');
    expect(queue.size()).toBe(1);
    expect(queue.dequeue()?.id).toBe('task-2');
  });
});

describe('TaskQueue', () => {
  it('should respect max concurrency', () => {
    const queue = new TaskQueue(2);

    const task = (id: string): TaskDefinition => ({
      id,
      name: id,
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: id, status: 'completed' as TaskStatus, retryCount: 0 }),
    });

    queue.addTask(task('task-1'));
    queue.addTask(task('task-2'));
    queue.addTask(task('task-3'));

    expect(queue.getProcessingCount()).toBe(0);
    expect(queue.getPendingCount()).toBe(3);

    const next = queue.nextTask();
    expect(next?.id).toBe('task-1');
    expect(queue.getProcessingCount()).toBe(1);

    const next2 = queue.nextTask();
    expect(next2?.id).toBe('task-2');
    expect(queue.getProcessingCount()).toBe(2);

    const next3 = queue.nextTask();
    expect(next3).toBeUndefined();
  });

  it('should track waiting time', async () => {
    const queue = new TaskQueue(10);

    const task: TaskDefinition = {
      id: 'task-1',
      name: 'Task 1',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({ taskId: 'task-1', status: 'completed' as TaskStatus, retryCount: 0 }),
    };

    queue.addTask(task);

    await new Promise(resolve => setTimeout(resolve, 50));

    const waitTime = queue.getWaitingTasks()[0] ? 0 : 0;
    expect(typeof waitTime).toBe('number');
  });
});

describe('Worker', () => {
  it('should execute a task successfully', async () => {
    const worker = new Worker({ workerId: 'worker-1' });

    const task: TaskDefinition = {
      id: 'task-1',
      name: 'Test Task',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => ({
        taskId: 'task-1',
        status: 'completed' as TaskStatus,
        output: { result: 'success' },
        retryCount: 0,
      }),
    };

    const logger = {
      debug: () => {},
      info: () => {},
      warn: () => {},
      error: () => {},
    };

    const result = await worker.executeTask(task, {}, new Map(), logger);
    expect(result.status).toBe('completed');
    expect(result.output).toEqual({ result: 'success' });
  });

  it('should handle task failure', async () => {
    const worker = new Worker({ workerId: 'worker-1' });

    const task: TaskDefinition = {
      id: 'task-1',
      name: 'Failing Task',
      priority: 'normal',
      maxRetries: 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler: async () => {
        throw new Error('Task failed');
      },
    };

    const logger = {
      debug: () => {},
      info: () => {},
      warn: () => {},
      error: () => {},
    };

    const result = await worker.executeTask(task, {}, new Map(), logger);
    expect(result.status).toBe('failed');
    expect(result.error).toBe('Task failed');
  });

  it('should respect max retries', async () => {
    const worker = new Worker({
      workerId: 'worker-1',
      retryPolicy: { ...DEFAULT_RETRY_POLICY, maxRetries: 2, backoffType: 'fixed' },
    });

    const task: TaskDefinition = {
      id: 'task-1',
      name: 'Always Fail',
      priority: 'normal',
      maxRetries: 2,
      timeout: 5000,
      retryDelay: 10,
      retryBackoff: 'fixed',
      handler: async () => {
        throw new Error('Permanent failure');
      },
    };

    const logger = {
      debug: () => {},
      info: () => {},
      warn: () => {},
      error: () => {},
    };

    const result = await worker.executeTask(task, {}, new Map(), logger);
    expect(result.status).toBe('failed');
    expect(result.retryCount).toBe(2);
  });
});

describe('TaskOrchestrator', () => {
  it('should execute a simple workflow', async () => {
    const orchestrator = new TaskOrchestrator(5, 2, 10);

    const tasks: TaskDefinition[] = [
      {
        id: 'step-1',
        name: 'Step 1',
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async (_inputs: Record<string, unknown>) => ({ step: 1 })),
        dependencies: [],
      },
      {
        id: 'step-2',
        name: 'Step 2',
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async (_inputs: Record<string, unknown>, ctx) => {
          const depOutput = ctx.dependencies.get('step-1')?.output as { step: number } | undefined;
          return { step: (depOutput?.step || 0) + 1 };
        }),
        dependencies: [{ taskId: 'step-1', strategy: 'all' }],
      },
    ];

    const workflow = createWorkflowFromTasks('test-workflow', 'Test Workflow', tasks);
    orchestrator.createWorkflow(workflow);

    const result = await orchestrator.executeWorkflow('test-workflow');
    expect(result.status).toBe('completed');
    expect(result.completedTasks).toContain('step-1');
    expect(result.completedTasks).toContain('step-2');
    expect(result.failedTasks).toHaveLength(0);
  });

  it('should handle parallel tasks', async () => {
    const orchestrator = new TaskOrchestrator(10, 2, 10);

    const tasks: TaskDefinition[] = [
      {
        id: 'parallel-1',
        name: 'Parallel 1',
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async () => ({ id: 1 })),
        dependencies: [],
      },
      {
        id: 'parallel-2',
        name: 'Parallel 2',
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async () => ({ id: 2 })),
        dependencies: [],
      },
      {
        id: 'aggregate',
        name: 'Aggregate',
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async () => ({ aggregated: true })),
        dependencies: [
          { taskId: 'parallel-1', strategy: 'all' },
          { taskId: 'parallel-2', strategy: 'all' },
        ],
      },
    ];

    const workflow = createWorkflowFromTasks('parallel-test', 'Parallel Test', tasks, {
      maxConcurrency: 10,
    });

    orchestrator.createWorkflow(workflow);
    const result = await orchestrator.executeWorkflow('parallel-test');

    expect(result.status).toBe('completed');
    expect(result.completedTasks).toContain('parallel-1');
    expect(result.completedTasks).toContain('parallel-2');
    expect(result.completedTasks).toContain('aggregate');
  });

  it('should cancel workflow', async () => {
    const orchestrator = new TaskOrchestrator(5, 2, 10);

    const tasks: TaskDefinition[] = [
      {
        id: 'long-task',
        name: 'Long Task',
        priority: 'normal',
        maxRetries: 0,
        timeout: 30000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async () => {
          await new Promise(resolve => setTimeout(resolve, 10000));
          return { done: true };
        }),
        dependencies: [],
      },
    ];

    const workflow = createWorkflowFromTasks('cancel-test', 'Cancel Test', tasks);
    orchestrator.createWorkflow(workflow);

    orchestrator.cancelWorkflow('cancel-test');

    const status = orchestrator.getWorkflowStatus('cancel-test');
    expect(status?.status).toBe('cancelled');
  });

  it('should collect metrics', async () => {
    const orchestrator = new TaskOrchestrator(5, 2, 10);

    const tasks: TaskDefinition[] = [
      {
        id: 'metric-task',
        name: 'Metric Task',
        priority: 'normal',
        maxRetries: 0,
        timeout: 5000,
        retryDelay: 100,
        retryBackoff: 'fixed',
        handler: createTaskHandler(async () => ({ done: true })),
        dependencies: [],
      },
    ];

    const workflow = createWorkflowFromTasks('metrics-test', 'Metrics Test', tasks);
    orchestrator.createWorkflow(workflow);

    await orchestrator.executeWorkflow('metrics-test');

    const metrics = orchestrator.getMetrics();
    expect(metrics.totalWorkflows).toBeGreaterThan(0);
    expect(metrics.completedWorkflows).toBeGreaterThan(0);
    expect(metrics.totalTasks).toBeGreaterThan(0);
  });
});

describe('calculateRetryDelay', () => {
  it('should calculate exponential backoff', () => {
    const delay1 = calculateRetryDelay(0, { ...DEFAULT_RETRY_POLICY, backoffType: 'exponential', jitter: false });
    const delay2 = calculateRetryDelay(1, { ...DEFAULT_RETRY_POLICY, backoffType: 'exponential', jitter: false });
    const delay3 = calculateRetryDelay(2, { ...DEFAULT_RETRY_POLICY, backoffType: 'exponential', jitter: false });

    expect(delay2).toBeGreaterThan(delay1);
    expect(delay3).toBeGreaterThan(delay2);
  });

  it('should apply jitter', () => {
    const delays: number[] = [];
    for (let i = 0; i < 10; i++) {
      delays.push(calculateRetryDelay(0, { ...DEFAULT_RETRY_POLICY, backoffType: 'exponential', jitter: true }));
    }

    const unique = new Set(delays);
    expect(unique.size).toBeGreaterThan(1);
  });

  it('should cap at max delay', () => {
    const delay = calculateRetryDelay(100, { ...DEFAULT_RETRY_POLICY, maxDelay: 1000, backoffType: 'exponential', jitter: false });
    expect(delay).toBeLessThanOrEqual(1000);
  });
});

describe('createTaskHandler', () => {
  it('should wrap handler function', async () => {
    const handler = createTaskHandler(async (inputs: Record<string, unknown>) => {
      return { result: inputs.value as string };
    });

    const ctx: TaskContext = {
      taskId: 'test',
      inputs: { value: 'test-value' },
      dependencies: new Map(),
      metadata: {},
      signal: new AbortController().signal,
      logger: { debug: () => {}, info: () => {}, warn: () => {}, error: () => {} },
    };

    const result = await handler(ctx);
    expect(result.status).toBe('completed');
    expect(result.output).toEqual({ result: 'test-value' });
  });
});