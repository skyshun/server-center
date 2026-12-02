import { ref } from 'vue';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';
import type { AsyncTask, NodeItem, NodeMetrics, NodeProcess } from '@/api/client';

export type StreamStatus = 'disconnected' | 'connecting' | 'connected';
export type RealtimeListener = (payload: unknown) => void;

const status = ref<StreamStatus>('disconnected');
const listeners = new Map<string, Set<RealtimeListener>>();
let eventSource: EventSource | null = null;
let reconnectTimer: number | null = null;
let currentToken = '';
let attempt = 0;

function emitEvent(eventName: string, payload: unknown) {
  const set = listeners.get(eventName);
  if (!set) return;
  for (const fn of set) {
    try {
      fn(payload);
    } catch {
      // Isolate individual subscriber errors from the global SSE loop.
    }
  }
}

export function onRealtimeEvent(eventName: string, listener: RealtimeListener): () => void {
  let set = listeners.get(eventName);
  if (!set) {
    set = new Set();
    listeners.set(eventName, set);
  }
  set.add(listener);
  return () => {
    set?.delete(listener);
  };
}

function clearReconnectTimer() {
  if (reconnectTimer !== null) {
    window.clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
}

function safeParse<T>(raw: string): T | null {
  try {
    return JSON.parse(raw) as T;
  } catch {
    return null;
  }
}

function openConnection(token: string) {
  clearReconnectTimer();
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
  if (!token) {
    status.value = 'disconnected';
    return;
  }

  currentToken = token;
  status.value = 'connecting';
  const url = `/api/v1/stream?token=${encodeURIComponent(token)}`;
  const es = new EventSource(url);
  eventSource = es;

  const nodesStore = useNodesStore();
  const tasksStore = useTasksStore();

  es.addEventListener('connected', () => {
    attempt = 0;
    status.value = 'connected';
  });

  es.onopen = () => {
    attempt = 0;
    status.value = 'connected';
  };

  es.addEventListener('node.online', (ev) => {
    const data = safeParse<NodeItem>((ev as MessageEvent).data);
    if (data) nodesStore.applyNodeOnline(data);
  });

  es.addEventListener('node.offline', (ev) => {
    const data = safeParse<{ node_id: string; last_heartbeat_at?: number }>(
      (ev as MessageEvent).data
    );
    if (data) nodesStore.applyNodeOffline(data);
  });

  es.addEventListener('node.heartbeat', (ev) => {
    const data = safeParse<{
      node_id: string;
      last_heartbeat: number;
      agent_rss_bytes?: number;
      load1?: number;
      running_procs?: number;
      agent_uptime_sec?: number;
    }>((ev as MessageEvent).data);
    if (data) nodesStore.applyHeartbeat(data);
  });

  es.addEventListener('node.metrics', (ev) => {
    const data = safeParse<{ node_id: string; metrics: NodeMetrics; processes?: NodeProcess[] }>(
      (ev as MessageEvent).data
    );
    if (data) nodesStore.applyMetrics(data);
  });

  es.addEventListener('process.updated', (ev) => {
    const data = safeParse<{ node_id: string; processes: NodeProcess[] }>(
      (ev as MessageEvent).data
    );
    if (data) nodesStore.applyProcessesUpdated(data);
  });

  es.addEventListener('task.created', (ev) => {
    const task = safeParse<AsyncTask>((ev as MessageEvent).data);
    if (task) tasksStore.upsertTask(task);
  });

  const handleTaskProgress = (ev: Event) => {
    const payload = safeParse<{ task?: AsyncTask }>((ev as MessageEvent).data);
    if (payload?.task) tasksStore.upsertTask(payload.task);
  };
  es.addEventListener('task.progress', handleTaskProgress);
  es.addEventListener('task.completed', handleTaskProgress);

  const forwardedEvents = [
    'cron.jobs.updated',
    'cron.run.updated',
    'cron.runs.synced',
    'node.cron_synced',
    'alert.fired',
    'alert.resolved',
    'alert.silenced',
    'audit.appended',
    'queue.updated',
  ];
  for (const name of forwardedEvents) {
    es.addEventListener(name, (ev) => {
      const parsed = safeParse<unknown>((ev as MessageEvent).data);
      if (parsed !== null) emitEvent(name, parsed);
    });
  }

  es.onerror = () => {
    if (eventSource !== es) return;
    es.close();
    eventSource = null;
    status.value = 'disconnected';

    // Exponential backoff reconnect (1s -> 2s -> 4s ... max 15s)
    const delayMs = Math.min(15000, 1000 * Math.pow(2, Math.min(attempt, 4)));
    attempt++;
    clearReconnectTimer();
    reconnectTimer = window.setTimeout(() => {
      if (currentToken) {
        openConnection(currentToken);
      }
    }, delayMs);
  };
}

/**
 * Global singleton SSE multiplexer shared across the entire SPA so the browser maintains
 * exactly one /api/v1/stream connection for heartbeats, metrics, process updates, and task progress.
 */
export function useRealtimeStream() {
  function connect(token: string) {
    if (!token) return;
    if (eventSource && currentToken === token && status.value !== 'disconnected') {
      return;
    }
    openConnection(token);
  }

  function disconnect() {
    currentToken = '';
    attempt = 0;
    clearReconnectTimer();
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
    status.value = 'disconnected';
  }

  return {
    status,
    connect,
    disconnect,
  };
}
