# agent-task-orchestrator

[![Build](https://github.com/Retsumdk/agent-task-orchestrator/workflows/CI/badge.svg)](https://github.com/Retsumdk/agent-task-orchestrator/actions)
[![TypeScript](https://img.shields.io/badge/TypeScript-3178C6?style=flat-square&logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Node.js](https://img.shields.io/badge/Node.js-339933?style=flat-square&logo=nodedotjs&logoColor=white)](https://nodejs.org/)
[![MIT License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

> Multi-agent workflow orchestration engine with dependency graphs, parallel execution, and failure recovery.

## Features

- **Dependency Graph Management**: Build complex task graphs with automatic cycle detection and topological sorting
- **Parallel Execution**: Run independent tasks concurrently with configurable max concurrency
- **Priority Queuing**: Task priority system (critical, high, normal, low, background) with depth-aware scheduling
- **Retry Logic**: Configurable retry policies with exponential, linear, or fixed backoff strategies
- **Worker Pool**: Dynamic worker pool with auto-scaling capabilities
- **Workflow Lifecycle**: Complete workflow management (create, execute, cancel, monitor)
- **Comprehensive Metrics**: Real-time metrics on workflow and task execution
- **TypeScript Native**: Full TypeScript support with comprehensive type definitions

## Installation

```bash
git clone https://github.com/Retsumdk/agent-task-orchestrator.git
cd agent-task-orchestrator
bun install
```

## Quick Start

```typescript
import {
  TaskOrchestrator,
  createTaskHandler,
  createWorkflowFromTasks,
  TaskDefinition,
  TaskContext,
} from 'agent-task-orchestrator';

const orchestrator = new TaskOrchestrator(10, 2, 20);

const fetchData = createTaskHandler(async (inputs: Record) => {
  const data = await fetchFromAPI(inputs.source as string);
  return { data };
});

const processData = createTaskHandler(async (inputs: Record, ctx: TaskContext) => {
  const sourceData = ctx.dependencies.get('fetch')?.output?.data;
  return { processed: transform(sourceData) };
});

const tasks: TaskDefinition[] = [
  {
    id: 'fetch',
    name: 'Fetch Data',
    priority: 'high',
    maxRetries: 3,
    timeout: 30000,
    retryDelay: 1000,
    retryBackoff: 'exponential',
    handler: fetchData,
    dependencies: [],
    metadata: { source: 'https://api.example.com' },
  },
  {
    id: 'process',
    name: 'Process Data',
    priority: 'normal',
    maxRetries: 2,
    timeout: 15000,
    retryDelay: 500,
    retryBackoff: 'linear',
    handler: processData,
    dependencies: [{ taskId: 'fetch', strategy: 'all', requiredStatus: ['completed'] }],
  },
];

const workflow = createWorkflowFromTasks('my-workflow', 'My Workflow', tasks, {
  maxConcurrency: 5,
  failureMode: 'continue',
});

orchestrator.createWorkflow(workflow);
const result = await orchestrator.executeWorkflow('my-workflow');
console.log(`Workflow ${result.status}: ${result.completedTasks.length} completed, ${result.failedTasks.length} failed`);
```

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      TaskOrchestrator                           │
├─────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────┐  │
│  │TaskScheduler │    │  TaskQueue   │    │    WorkerPool    │  │
│  │ (Dependency  │    │  (Priority   │    │   (Dynamic Worker│  │
│  │    Graph)    │    │    Queue)    │    │   Management)    │  │
│  └──────────────┘    └──────────────┘    └──────────────────┘  │
│        │                  │                      │             │
│        └──────────────────┼──────────────────────┘             │
│                           │                                    │
│  ┌────────────────────────────────────────────────────────┐   │
│  │                    WorkflowState                       │   │
│  │  - tasks: Map<TaskId, TaskStatus>                       │   │
│  │  - results: Map<TaskId, TaskResult>                     │   │
│  │  - completedTasks / failedTasks / runningTasks          │   │
│  └────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### Core Components

#### DependencyGraph
Manages task dependencies with cycle detection and topological sorting:
- `addTask(task)`: Add a task to the graph
- `addDependency(fromId, dep)`: Add a dependency edge
- `hasCycle()`: Detect cycles in the graph
- `topologicalSort()`: Get valid execution order
- `getReadyTasks()`: Get tasks ready to execute

#### PriorityQueue
Binary heap-based priority queue with:
- Priority levels: critical (1000), high (100), normal (10), low (1), background (0)
- Depth-aware scheduling for dependency chains
- O(log n) enqueue/dequeue operations

#### WorkerPool
Dynamic worker pool with:
- Configurable min/max workers
- Auto-scaling based on workload
- Task execution with timeout and abort support
- Retry with configurable backoff policies

#### TaskOrchestrator
Main orchestration engine providing:
- Workflow registration and validation
- Async workflow execution
- Real-time metrics collection
- Workflow cancellation

## API Reference

### TaskDefinition

```typescript
interface TaskDefinition<T = unknown> {
  id: string;                      // Unique task identifier
  name: string;                    // Human-readable name
  priority: TaskPriority;          // 'critical' | 'high' | 'normal' | 'low' | 'background'
  handler: TaskHandler<T>;         // Async function to execute
  dependencies?: TaskDependency[]; // Task dependencies
  maxRetries: number;              // Max retry attempts
  timeout: number;                // Task timeout in ms
  retryDelay: number;             // Initial retry delay in ms
  retryBackoff: 'linear' | 'exponential' | 'fixed';
  metadata?: Record<string, unknown>; // Custom metadata
}
```

### TaskDependency

```typescript
interface TaskDependency {
  taskId: string;              // ID of the dependent task
  strategy: 'all' | 'any' | 'none'; // How to handle multiple deps
  requiredStatus?: TaskStatus[]; // Required status (default: ['completed'])
}
```

### WorkflowDefinition

```typescript
interface WorkflowDefinition {
  id: string;              // Unique workflow identifier
  name: string;            // Human-readable name
  tasks: TaskDefinition[]; // Tasks in the workflow
  maxConcurrency: number;   // Max parallel tasks
  failureMode: 'fail-fast' | 'fail-all' | 'continue';
  onComplete?: WorkflowCallback;
  onFailure?: WorkflowCallback;
}
```

### TaskResult

```typescript
interface TaskResult<T = unknown> {
  taskId: string;
  status: TaskStatus; // 'pending' | 'queued' | 'running' | 'completed' | 'failed' | 'cancelled' | 'retrying'
  output?: T;
  error?: string;
  startedAt?: number;
  completedAt?: number;
  retryCount: number;
  metadata?: Record<string, unknown>;
}
```

### WorkflowResult

```typescript
interface WorkflowResult {
  workflowId: string;
  status: WorkflowStatus; // 'pending' | 'running' | 'completed' | 'failed' | 'cancelled'
  completedTasks: string[];
  failedTasks: string[];
  cancelledTasks: string[];
  startedAt: number;
  completedAt?: number;
  totalDuration?: number;
  error?: string;
}
```

### OrchestratorMetrics

```typescript
interface OrchestratorMetrics {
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
```

## CLI Usage

### Run Demo Workflow

```bash
bun run src/index.ts demo
```

### Run Benchmark

```bash
bun run src/index.ts benchmark --tasks 100 --concurrency 20
```

## Configuration Options

### TaskOrchestrator

```typescript
const orchestrator = new TaskOrchestrator(
  maxConcurrency: 10,  // Max tasks to queue
  minWorkers: 2,      // Min workers in pool
  maxWorkers: 20      // Max workers in pool
);
```

### WorkerPool

```typescript
const worker = new Worker({
  workerId: 'worker-1',
  timeout: 60000,     // Task timeout
  heartbeatInterval: 5000,  // Heartbeat interval
  retryPolicy: {
    maxRetries: 3,
    initialDelay: 1000,
    maxDelay: 30000,
    backoffMultiplier: 2,
    backoffType: 'exponential',
    jitter: true,
  },
});
```

## Retry Policy

The retry policy supports three backoff strategies:

- **exponential**: Delay = initialDelay * (backoffMultiplier ^ attempt)
- **linear**: Delay = initialDelay * (1 + attempt * backoffMultiplier)
- **fixed**: Delay = initialDelay (no growth)

Jitter adds randomization to prevent thundering herd:

```typescript
const policy = {
  maxRetries: 3,
  initialDelay: 1000,
  maxDelay: 30000,
  backoffMultiplier: 2,
  backoffType: 'exponential',
  jitter: true, // Adds ±25% randomization
};
```

## Error Handling

The orchestrator provides structured error types:

```typescript
import { WorkflowValidationError, WorkflowExecutionError } from 'agent-task-orchestrator';

try {
  orchestrator.registerWorkflow(invalidWorkflow);
} catch (e) {
  if (e instanceof WorkflowValidationError) {
    console.log('Validation errors:', e.errors);
  }
}
```

## Metrics

Get real-time metrics for monitoring:

```typescript
const metrics = orchestrator.getMetrics();
console.log(`
  Active Workflows: ${metrics.activeWorkflows}
  Completed: ${metrics.completedWorkflows}
  Failed: ${metrics.failedWorkflows}
  Running Tasks: ${metrics.runningTasks}
  Pending Tasks: ${metrics.pendingTasks}
  Worker Count: ${metrics.workerCount}
  Avg Task Duration: ${metrics.averageTaskDuration}ms
`);
```

## Testing

```bash
bun test
```

## 🔗 Related Repos

| Project | Description |
|---------|-------------|
| [agent-communication-protocol](https://github.com/Retsumdk/agent-communication-protocol) | Inter-agent message passing with delivery guarantees |
| [agent-memory-store](https://github.com/Retsumdk/agent-memory-store) | Persistent memory storage for AI agents |
| [agent-a2a-bridge](https://github.com/Retsumdk/agent-a2a-bridge) | Production-ready A2A protocol for multi-agent systems |
| [cron-scheduler-service](https://github.com/Retsumdk/cron-scheduler-service) | Distributed cron with leader election |

## License

MIT License

---

Built by [Retsumdk](https://github.com/Retsumdk)
