export * from './types/task.js';
export { DependencyGraph, TaskScheduler, CycleDetectedError } from './graph/dependency-graph.js';
export { PriorityQueue, TaskQueue } from './queue/priority-queue.js';
export { Worker, WorkerPool } from './worker/worker.js';
export {
  TaskOrchestrator,
  WorkflowValidationError,
  WorkflowExecutionError,
  createTaskHandler,
  createWorkflowFromTasks,
} from './orchestrator/orchestrator.js';

import { Command } from 'commander';
import {
  TaskOrchestrator,
  WorkflowDefinition,
  createTaskHandler,
  createWorkflowFromTasks,
  TaskDefinition,
  TaskContext,
  TaskResult,
  TaskLogger,
} from './index.js';

function createLogger(prefix: string): TaskLogger {
  return {
    debug: (msg: string, meta?: Record<string, unknown>) => console.debug(`[${prefix}] ${msg}`, meta || {}),
    info: (msg: string, meta?: Record<string, unknown>) => console.info(`[${prefix}] ${msg}`, meta || {}),
    warn: (msg: string, meta?: Record<string, unknown>) => console.warn(`[${prefix}] ${msg}`, meta || {}),
    error: (msg: string, meta?: Record<string, unknown>) => console.error(`[${prefix}] ${msg}`, meta || {}),
  };
}

async function demoWorkflow() {
  const logger = createLogger('DEMO');
  const orchestrator = new TaskOrchestrator(5, 2, 10);

  const fetchData = async (inputs: Record<string, unknown>, _ctx: TaskContext): Promise<{ data: string }> => {
    await new Promise(resolve => setTimeout(resolve, 500));
    return { data: `Fetched: ${inputs.source || 'unknown'}` };
  };

  const processData = async (inputs: Record<string, unknown>, ctx: TaskContext): Promise<{ processed: string }> => {
    const deps = ctx.dependencies;
    let sourceData = 'default';

    for (const [_depId, result] of deps) {
      if (result.output && typeof result.output === 'object' && 'data' in result.output) {
        sourceData = (result.output as { data: string }).data;
      }
    }

    await new Promise(resolve => setTimeout(resolve, 300));
    return { processed: `Processed: ${sourceData}` };
  };

  const saveResult = async (inputs: Record<string, unknown>, ctx: TaskContext): Promise<{ saved: boolean }> => {
    const deps = ctx.dependencies;
    let processedData = 'default';

    for (const [_depId, result] of deps) {
      if (result.output && typeof result.output === 'object' && 'processed' in result.output) {
        processedData = (result.output as { processed: string }).processed;
      }
    }

    logger.info(`Saving result: ${processedData}`, { destination: inputs.destination });
    await new Promise(resolve => setTimeout(resolve, 200));
    return { saved: true };
  };

  const tasks: TaskDefinition[] = [
    {
      id: 'fetch-1',
      name: 'Fetch Data',
      priority: 'high',
      maxRetries: 2,
      timeout: 10000,
      retryDelay: 1000,
      retryBackoff: 'exponential',
      handler: createTaskHandler(fetchData),
      dependencies: [],
      metadata: { source: 'api-1' },
    },
    {
      id: 'process-1',
      name: 'Process Data',
      priority: 'high',
      maxRetries: 2,
      timeout: 10000,
      retryDelay: 1000,
      retryBackoff: 'exponential',
      handler: createTaskHandler(processData),
      dependencies: [{ taskId: 'fetch-1', strategy: 'all', requiredStatus: ['completed'] }],
    },
    {
      id: 'save-1',
      name: 'Save Result',
      priority: 'normal',
      maxRetries: 3,
      timeout: 15000,
      retryDelay: 2000,
      retryBackoff: 'exponential',
      handler: createTaskHandler(saveResult),
      dependencies: [{ taskId: 'process-1', strategy: 'all', requiredStatus: ['completed'] }],
    },
    {
      id: 'fetch-2',
      name: 'Fetch Secondary Data',
      priority: 'normal',
      maxRetries: 2,
      timeout: 10000,
      retryDelay: 1000,
      retryBackoff: 'exponential',
      handler: createTaskHandler(fetchData),
      dependencies: [],
      metadata: { source: 'api-2' },
    },
    {
      id: 'aggregate',
      name: 'Aggregate Results',
      priority: 'high',
      maxRetries: 1,
      timeout: 8000,
      retryDelay: 500,
      retryBackoff: 'linear',
      handler: createTaskHandler(async (inputs: Record<string, unknown>, ctx: TaskContext): Promise<{ aggregated: string }> => {
        const deps = ctx.dependencies;
        const results: string[] = [];

        for (const [_depId, result] of deps) {
          if (result.output && typeof result.output === 'object') {
            if ('data' in result.output) results.push((result.output as { data: string }).data);
            if ('processed' in result.output) results.push((result.output as { processed: string }).processed);
          }
        }

        await new Promise(resolve => setTimeout(resolve, 200));
        return { aggregated: `Aggregated: ${results.join(', ')}` };
      }),
      dependencies: [
        { taskId: 'fetch-1', strategy: 'all', requiredStatus: ['completed'] },
        { taskId: 'fetch-2', strategy: 'all', requiredStatus: ['completed'] },
        { taskId: 'process-1', strategy: 'all', requiredStatus: ['completed'] },
      ],
    },
  ];

  const workflow = createWorkflowFromTasks('demo-workflow', 'Demo Workflow', tasks, {
    maxConcurrency: 3,
    failureMode: 'continue',
  });

  const workflowId = orchestrator.createWorkflow(workflow);
  logger.info(`Created workflow: ${workflowId}`);

  const metrics = orchestrator.getMetrics();
  logger.info('Initial metrics', metrics);

  const result = await orchestrator.executeWorkflow(workflowId);

  logger.info('Workflow completed', {
    workflowId: result.workflowId,
    status: result.status,
    completedTasks: result.completedTasks.length,
    failedTasks: result.failedTasks.length,
    duration: result.totalDuration,
  });

  const finalMetrics = orchestrator.getMetrics();
  logger.info('Final metrics', finalMetrics);

  return result;
}

async function runBenchmark(taskCount: number, maxConcurrency: number): Promise<void> {
  const logger = createLogger('BENCHMARK');
  const orchestrator = new TaskOrchestrator(maxConcurrency, 4, 20);

  const tasks: TaskDefinition[] = [];

  for (let i = 0; i < taskCount; i++) {
    const taskId = `task-${i}`;
    const handler = createTaskHandler(async (inputs: Record<string, unknown>): Promise<{ id: string }> => {
      const delay = typeof inputs.delay === 'number' ? inputs.delay : 50;
      await new Promise(resolve => setTimeout(resolve, delay));
      return { id: inputs.taskId as string };
    });

    tasks.push({
      id: taskId,
      name: `Task ${i}`,
      priority: i % 10 === 0 ? 'critical' : i % 5 === 0 ? 'high' : 'normal',
      maxRetries: i % 3 === 0 ? 2 : 0,
      timeout: 5000,
      retryDelay: 100,
      retryBackoff: 'fixed',
      handler,
      dependencies: i > 0 ? [{ taskId: `task-${i - 1}`, strategy: 'all' }] : [],
      metadata: { index: i },
    });
  }

  const workflow = createWorkflowFromTasks('benchmark', `Benchmark (${taskCount} tasks)`, tasks, {
    maxConcurrency,
    failureMode: 'fail-fast',
  });

  const workflowId = orchestrator.createWorkflow(workflow);
  const start = Date.now();

  const result = await orchestrator.executeWorkflow(workflowId);
  const duration = Date.now() - start;

  logger.info('Benchmark results', {
    taskCount,
    maxConcurrency,
    status: result.status,
    completedTasks: result.completedTasks.length,
    failedTasks: result.failedTasks.length,
    duration,
    tasksPerSecond: (result.completedTasks.length / duration) * 1000,
  });
}

const program = new Command();

program
  .name('agent-task-orchestrator')
  .description('Multi-agent workflow orchestration engine with dependency graphs, parallel execution, and failure recovery')
  .version('1.0.0');

program
  .command('demo')
  .description('Run a demo workflow with sample tasks')
  .action(async () => {
    try {
      await demoWorkflow();
    } catch (e) {
      console.error('Demo failed:', e);
      process.exit(1);
    }
  });

program
  .command('benchmark')
  .description('Run a benchmark with synthetic tasks')
  .option('-c, --concurrency <number>', 'Maximum concurrency', '10')
  .option('-t, --tasks <number>', 'Number of tasks', '50')
  .action(async (opts) => {
    try {
      await runBenchmark(parseInt(opts.tasks), parseInt(opts.concurrency));
    } catch (e) {
      console.error('Benchmark failed:', e);
      process.exit(1);
    }
  });

program.parse(process.argv);