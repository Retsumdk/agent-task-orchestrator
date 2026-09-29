import { TaskDefinition, TaskPriority, PRIORITY_WEIGHTS } from '../types/task.js';

interface QueueItem {
  task: TaskDefinition;
  priority: number;
  addedAt: number;
  depth: number;
  seq: number;
}

export class PriorityQueue {
  private seq = 0;
  private heap: QueueItem[] = [];
  private taskIndex: Map<string, number> = new Map();
  private compareFn: (a: QueueItem, b: QueueItem) => number;

  constructor(compareFn?: (a: QueueItem, b: QueueItem) => number) {
    this.compareFn = compareFn || this.defaultCompare;
  }

  private defaultCompare(a: QueueItem, b: QueueItem): number {
    if (a.priority !== b.priority) {
      return a.priority - b.priority;
    }
    if (a.depth !== b.depth) {
      return a.depth - b.depth;
    }
    return a.addedAt - b.addedAt || a.seq - b.seq;
  }

  private swap(i: number, j: number): void {
    const temp = this.heap[i];
    this.heap[i] = this.heap[j];
    this.heap[j] = temp;
    this.taskIndex.set(this.heap[i].task.id, i);
    this.taskIndex.set(this.heap[j].task.id, j);
  }

  private parent(index: number): number {
    return Math.floor((index - 1) / 2);
  }

  private leftChild(index: number): number {
    return 2 * index + 1;
  }

  private rightChild(index: number): number {
    return 2 * index + 2;
  }

  private bubbleUp(index: number): void {
    while (index > 0) {
      const parentIdx = this.parent(index);
      if (this.compareFn(this.heap[index], this.heap[parentIdx]) >= 0) {
        break;
      }
      this.swap(index, parentIdx);
      index = parentIdx;
    }
  }

  private bubbleDown(index: number): void {
    const length = this.heap.length;
    while (true) {
      const leftIdx = this.leftChild(index);
      const rightIdx = this.rightChild(index);
      let smallest = index;

      if (leftIdx < length && this.compareFn(this.heap[leftIdx], this.heap[smallest]) < 0) {
        smallest = leftIdx;
      }
      if (rightIdx < length && this.compareFn(this.heap[rightIdx], this.heap[smallest]) < 0) {
        smallest = rightIdx;
      }

      if (smallest === index) {
        break;
      }

      this.swap(index, smallest);
      index = smallest;
    }
  }

  enqueue(task: TaskDefinition, depth: number = 0): void {
    const priority = this.calculatePriority(task);
    const item: QueueItem = {
      task,
      priority,
      addedAt: Date.now(),
      depth,
      seq: ++this.seq,
    };

    const index = this.heap.length;
    this.heap.push(item);
    this.taskIndex.set(task.id, index);
    this.bubbleUp(index);
  }

  dequeue(): TaskDefinition | undefined {
    if (this.heap.length === 0) {
      return undefined;
    }

    const min = this.heap[0];
    this.taskIndex.delete(min.task.id);

    const last = this.heap.pop()!;
    if (this.heap.length > 0) {
      this.heap[0] = last;
      this.taskIndex.set(last.task.id, 0);
      this.bubbleDown(0);
    }

    return min.task;
  }

  peek(): TaskDefinition | undefined {
    return this.heap[0]?.task;
  }

  remove(taskId: string): boolean {
    const index = this.taskIndex.get(taskId);
    if (index === undefined) {
      return false;
    }

    const removed = this.heap[index];
    const last = this.heap.pop()!;
    this.taskIndex.delete(taskId);

    if (index < this.heap.length) {
      this.heap[index] = last;
      this.taskIndex.set(last.task.id, index);

      if (this.compareFn(last, removed) < 0) {
        this.bubbleUp(index);
      } else {
        this.bubbleDown(index);
      }
    }

    return true;
  }

  contains(taskId: string): boolean {
    return this.taskIndex.has(taskId);
  }

  updatePriority(taskId: string, newPriority: TaskPriority): void {
    const index = this.taskIndex.get(taskId);
    if (index === undefined) {
      return;
    }

    const item = this.heap[index];
    item.priority = this.calculatePriorityByValue(newPriority);

    if (this.compareFn(item, this.heap[this.parent(index)]) < 0) {
      this.bubbleUp(index);
    } else {
      this.bubbleDown(index);
    }
  }

  private calculatePriority(task: TaskDefinition): number {
    const basePriority = PRIORITY_WEIGHTS[task.priority];
    return -basePriority;
  }

  private calculatePriorityByValue(priority: TaskPriority): number {
    return -PRIORITY_WEIGHTS[priority];
  }

  size(): number {
    return this.heap.length;
  }

  isEmpty(): boolean {
    return this.heap.length === 0;
  }

  clear(): void {
    this.heap = [];
    this.taskIndex.clear();
  }

  toArray(): TaskDefinition[] {
    return this.heap.map(item => item.task);
  }

  getWaitingTime(taskId: string): number | undefined {
    const index = this.taskIndex.get(taskId);
    if (index === undefined) {
      return undefined;
    }
    return Date.now() - this.heap[index].addedAt;
  }

  prioritize(taskId: string): void {
    const index = this.taskIndex.get(taskId);
    if (index === undefined) {
      return;
    }
    const item = this.heap[index];
    const newPriority = Math.max(item.priority - 1000, -PRIORITY_WEIGHTS.critical);
    item.priority = newPriority;
    this.bubbleUp(index);
  }
}

export class TaskQueue {
  private queue: PriorityQueue;
  private processing: Set<string> = new Set();
  private taskDefinitions: Map<string, TaskDefinition> = new Map();
  private maxConcurrency: number;

  constructor(maxConcurrency: number = 10) {
    this.queue = new PriorityQueue();
    this.maxConcurrency = maxConcurrency;
  }

  addTask(task: TaskDefinition, depth: number = 0): boolean {
    if (this.processing.has(task.id) || this.queue.contains(task.id)) {
      return false;
    }

    this.taskDefinitions.set(task.id, task);
    this.queue.enqueue(task, depth);
    return true;
  }

  addTasks(tasks: TaskDefinition[], depths?: number[]): number {
    let added = 0;
    for (let i = 0; i < tasks.length; i++) {
      const depth = depths?.[i] ?? 0;
      if (this.addTask(tasks[i], depth)) {
        added++;
      }
    }
    return added;
  }

  nextTask(): TaskDefinition | undefined {
    if (this.processing.size >= this.maxConcurrency) {
      return undefined;
    }

    const task = this.queue.dequeue();
    if (task) {
      this.processing.add(task.id);
    }
    return task;
  }

  completeTask(taskId: string): void {
    this.processing.delete(taskId);
  }

  failTask(taskId: string): void {
    this.processing.delete(taskId);
  }

  getTask(taskId: string): TaskDefinition | undefined {
    return this.taskDefinitions.get(taskId);
  }

  hasTask(taskId: string): boolean {
    return this.processing.has(taskId) || this.queue.contains(taskId);
  }

  isProcessing(taskId: string): boolean {
    return this.processing.has(taskId);
  }

  getPendingCount(): number {
    return this.queue.size();
  }

  getProcessingCount(): number {
    return this.processing.size;
  }

  getAvailableSlots(): number {
    return Math.max(0, this.maxConcurrency - this.processing.size);
  }

  canAcceptTasks(): boolean {
    return this.getAvailableSlots() > 0 && !this.queue.isEmpty();
  }

  setMaxConcurrency(max: number): void {
    this.maxConcurrency = max;
  }

  getMaxConcurrency(): number {
    return this.maxConcurrency;
  }

  clear(): void {
    this.queue.clear();
    this.processing.clear();
  }

  getTasks(): TaskDefinition[] {
    const pending = this.queue.toArray();
    const processing = Array.from(this.processing).map(id => this.taskDefinitions.get(id)!);
    return [...processing, ...pending].filter(Boolean);
  }

  removeTask(taskId: string): boolean {
    if (this.processing.has(taskId)) {
      this.processing.delete(taskId);
      return true;
    }
    return this.queue.remove(taskId);
  }

  getWaitingTasks(): TaskDefinition[] {
    return this.queue.toArray();
  }

  getProcessingTasks(): TaskDefinition[] {
    return Array.from(this.processing).map(id => this.taskDefinitions.get(id)!);
  }

  prioritizeTask(taskId: string): void {
    this.queue.prioritize(taskId);
  }

  getAverageWaitTime(): number {
    const tasks = this.queue.toArray();
    if (tasks.length === 0) {
      return 0;
    }

    const now = Date.now();
    let totalWait = 0;

    for (const task of tasks) {
      const waitTime = this.queue.getWaitingTime(task.id);
      if (waitTime !== undefined) {
        totalWait += waitTime;
      }
    }

    return totalWait / tasks.length;
  }
}
