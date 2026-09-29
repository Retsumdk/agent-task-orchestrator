import { TaskDependency, TaskDefinition, DependencyStrategy } from '../types/task.js';

export class CycleDetectedError extends Error {
  constructor(cycle: string[]) {
    super(`Dependency cycle detected: ${cycle.join(' -> ')}`);
    this.name = 'CycleDetectedError';
  }
}

export class DependencyNode {
  public readonly id: string;
  public readonly name: string;
  public incoming: Set<string> = new Set();
  public outgoing: Set<string> = new Set();
  public inDegree: number = 0;
  public outDegree: number = 0;

  constructor(id: string, name: string) {
    this.id = id;
    this.name = name;
  }
}

export class DependencyGraph {
  private nodes: Map<string, DependencyNode> = new Map();
  private adjacencyList: Map<string, Set<string>> = new Map();
  private reverseAdjacencyList: Map<string, Set<string>> = new Map();
  private pendingDependencies: Map<string, Array<{ fromId: string; dependency: TaskDependency }>> = new Map();

  addTask(task: TaskDefinition): void {
    if (this.nodes.has(task.id)) {
      throw new Error(`Task with id ${task.id} already exists in graph`);
    }

    const node = new DependencyNode(task.id, task.name);
    this.nodes.set(task.id, node);
    this.adjacencyList.set(task.id, new Set());
    this.reverseAdjacencyList.set(task.id, new Set());

    if (task.dependencies) {
      for (const dep of task.dependencies) {
        this.addDependency(task.id, dep);
      }
    }

    // Wire any edges that were waiting for this task to exist.
    const pending = this.pendingDependencies.get(task.id);
    if (pending) {
      this.pendingDependencies.delete(task.id);
      for (const { fromId, dependency } of pending) {
        this.addDependency(fromId, dependency);
      }
    }
  }

  addDependency(fromId: string, dependency: TaskDependency): void {
    const toId = dependency.taskId;

    if (!this.nodes.has(fromId)) {
      throw new Error(`Source task ${fromId} not found in graph`);
    }
    if (!this.nodes.has(toId)) {
      // Forward reference: the dependency task has not been added yet.
      // Queue the edge and wire it when the target task is registered.
      const pending = this.pendingDependencies.get(toId) || [];
      pending.push({ fromId, dependency });
      this.pendingDependencies.set(toId, pending);
      return;
    }

    this.adjacencyList.get(fromId)!.add(toId);
    this.reverseAdjacencyList.get(toId)!.add(fromId);

    const fromNode = this.nodes.get(fromId)!;
    const toNode = this.nodes.get(toId)!;

    fromNode.outgoing.add(toId);
    fromNode.outDegree++;
    toNode.incoming.add(fromId);
    toNode.inDegree++;
  }

  hasCycle(): boolean {
    const visited = new Set<string>();
    const recursionStack = new Set<string>();

    const dfs = (nodeId: string): boolean => {
      visited.add(nodeId);
      recursionStack.add(nodeId);

      const neighbors = this.adjacencyList.get(nodeId) || new Set();
      for (const neighbor of neighbors) {
        if (!visited.has(neighbor)) {
          if (dfs(neighbor)) return true;
        } else if (recursionStack.has(neighbor)) {
          return true;
        }
      }

      recursionStack.delete(nodeId);
      return false;
    };

    for (const nodeId of this.nodes.keys()) {
      if (!visited.has(nodeId)) {
        if (dfs(nodeId)) return true;
      }
    }

    return false;
  }

  getCycle(): string[] | null {
    const visited = new Set<string>();
    const parent = new Map<string, string>();
    const recursionStack = new Set<string>();

    const dfs = (nodeId: string): string[] | null => {
      visited.add(nodeId);
      recursionStack.add(nodeId);

      const neighbors = this.adjacencyList.get(nodeId) || new Set();
      for (const neighbor of neighbors) {
        if (!visited.has(neighbor)) {
          parent.set(neighbor, nodeId);
          const cycle = dfs(neighbor);
          if (cycle) return cycle;
        } else if (recursionStack.has(neighbor)) {
          const cycle: string[] = [neighbor];
          let current = nodeId;
          while (current !== neighbor) {
            cycle.unshift(current);
            current = parent.get(current)!;
            if (!current) break;
          }
          cycle.unshift(neighbor);
          return cycle;
        }
      }

      recursionStack.delete(nodeId);
      return null;
    };

    for (const nodeId of this.nodes.keys()) {
      if (!visited.has(nodeId)) {
        const cycle = dfs(nodeId);
        if (cycle) return cycle;
      }
    }

    return null;
  }

  topologicalSort(): string[] {
    if (this.hasCycle()) {
      const cycle = this.getCycle();
      throw new CycleDetectedError(cycle || ['unknown']);
    }

    const result: string[] = [];
    const inDegree = new Map<string, number>();
    const queue: string[] = [];

    for (const [nodeId] of this.nodes) {
      const depCount = this.adjacencyList.get(nodeId)?.size ?? 0;
      inDegree.set(nodeId, depCount);
      if (depCount === 0) {
        queue.push(nodeId);
      }
    }

    while (queue.length > 0) {
      const nodeId = queue.shift()!;
      result.push(nodeId);

      const dependents = this.reverseAdjacencyList.get(nodeId) || new Set();
      for (const dependent of dependents) {
        const newDegree = (inDegree.get(dependent) || 0) - 1;
        inDegree.set(dependent, newDegree);
        if (newDegree === 0) {
          queue.push(dependent);
        }
      }
    }

    if (result.length !== this.nodes.size) {
      throw new CycleDetectedError(['graph', 'partial']);
    }

    return result;
  }

  getReadyTasks(
    completedTasks: Set<string>,
    runningTasks: Set<string>,
    failedTasks: Set<string>
  ): string[] {
    const ready: string[] = [];

    for (const [nodeId, node] of this.nodes) {
      if (completedTasks.has(nodeId) || runningTasks.has(nodeId) || failedTasks.has(nodeId)) {
        continue;
      }

      const deps = this.adjacencyList.get(nodeId) || new Set();
      let canRun = true;

      for (const depId of deps) {
        if (!completedTasks.has(depId)) {
          if (failedTasks.has(depId)) {
            continue;
          }
          canRun = false;
          break;
        }
      }

      if (canRun) {
        ready.push(nodeId);
      }
    }

    return ready;
  }

  getTaskDependencies(taskId: string): TaskDependency[] {
    const deps: TaskDependency[] = [];
    const neighbors = this.adjacencyList.get(taskId) || new Set();

    for (const neighbor of neighbors) {
      deps.push({
        taskId: neighbor,
        strategy: 'all' as DependencyStrategy,
        requiredStatus: ['completed'],
      });
    }

    return deps;
  }

  getDependents(taskId: string): string[] {
    const dependents: string[] = [];
    const neighbors = this.reverseAdjacencyList.get(taskId) || new Set();

    for (const neighbor of neighbors) {
      dependents.push(neighbor);
    }

    return dependents;
  }

  getBlockingTasks(taskId: string): string[] {
    const blocking: string[] = [];
    const deps = this.reverseAdjacencyList.get(taskId) || new Set();

    for (const dep of deps) {
      blocking.push(dep);
    }

    return blocking;
  }

  getTaskDepth(taskId: string): number {
    const depths = new Map<string, number>();

    const computeDepth = (id: string, visited: Set<string>): number => {
      if (visited.has(id)) return 0;
      if (depths.has(id)) return depths.get(id)!;

      visited.add(id);

      const deps = this.adjacencyList.get(id) || new Set();
      let maxDepth = 0;

      for (const dep of deps) {
        maxDepth = Math.max(maxDepth, computeDepth(dep, visited));
      }

      const depth = maxDepth + 1;
      depths.set(id, depth);
      return depth;
    };

    return computeDepth(taskId, new Set());
  }

  removeTask(taskId: string): void {
    const node = this.nodes.get(taskId);
    if (!node) return;

    for (const depId of node.outgoing) {
      const depNode = this.nodes.get(depId);
      if (depNode) {
        depNode.incoming.delete(taskId);
        depNode.inDegree--;
      }
      this.reverseAdjacencyList.get(depId)?.delete(taskId);
    }

    for (const dependentId of node.incoming) {
      const dependentNode = this.nodes.get(dependentId);
      if (dependentNode) {
        dependentNode.outgoing.delete(taskId);
        dependentNode.outDegree--;
      }
      this.adjacencyList.get(dependentId)?.delete(taskId);
    }

    this.nodes.delete(taskId);
    this.adjacencyList.delete(taskId);
    this.reverseAdjacencyList.delete(taskId);
  }

  clear(): void {
    this.nodes.clear();
    this.adjacencyList.clear();
    this.reverseAdjacencyList.clear();
  }

  getNodeCount(): number {
    return this.nodes.size;
  }

  getEdgeCount(): number {
    let count = 0;
    for (const edges of this.adjacencyList.values()) {
      count += edges.size;
    }
    return count;
  }

  visualize(): string {
    const lines: string[] = ['digraph tasks {'];

    for (const [nodeId, node] of this.nodes) {
      lines.push(`  "${nodeId}" [label="${node.name}"];`);
    }

    for (const [nodeId, edges] of this.adjacencyList) {
      for (const targetId of edges) {
        lines.push(`  "${nodeId}" -> "${targetId}";`);
      }
    }

    lines.push('}');
    return lines.join('\n');
  }
}

export class TaskScheduler {
  private graph: DependencyGraph;
  private taskDefinitions: Map<string, TaskDefinition> = new Map();

  constructor() {
    this.graph = new DependencyGraph();
  }

  addTask(task: TaskDefinition): void {
    this.taskDefinitions.set(task.id, task);
    this.graph.addTask(task);
  }

  removeTask(taskId: string): void {
    this.taskDefinitions.delete(taskId);
    this.graph.removeTask(taskId);
  }

  validate(): { valid: boolean; errors: string[] } {
    const errors: string[] = [];

    if (this.graph.hasCycle()) {
      const cycle = this.graph.getCycle();
      errors.push(`Dependency cycle detected: ${cycle?.join(' -> ')}`);
    }

    const sorted = this.graph.topologicalSort();
    const seen = new Set<string>();

    for (const taskId of sorted) {
      const task = this.taskDefinitions.get(taskId);
      if (!task) continue;

      if (task.dependencies) {
        for (const dep of task.dependencies) {
          if (!this.taskDefinitions.has(dep.taskId)) {
            errors.push(`Task ${taskId} depends on non-existent task ${dep.taskId}`);
          }
          if (seen.has(dep.taskId) && !dep.strategy) {
            continue;
          }
        }
      }

      seen.add(taskId);
    }

    return { valid: errors.length === 0, errors };
  }

  getExecutionOrder(): string[] {
    return this.graph.topologicalSort();
  }

  getReadyTasks(
    completedTasks: Set<string>,
    runningTasks: Set<string>,
    failedTasks: Set<string>
  ): string[] {
    return this.graph.getReadyTasks(completedTasks, runningTasks, failedTasks);
  }

  getTaskDepth(taskId: string): number {
    return this.graph.getTaskDepth(taskId);
  }
}
