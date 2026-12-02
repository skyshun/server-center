import { computed, ref } from 'vue';
import { defineStore } from 'pinia';
import {
  apiDashboardSummary,
  apiListNodes,
  apiListProcesses,
  type DashboardSummary,
  type NodeItem,
  type NodeMetrics,
  type NodeProcess,
} from '@/api/client';

export const useNodesStore = defineStore('nodes', () => {
  const nodes = ref<NodeItem[]>([]);
  const processes = ref<NodeProcess[]>([]);
  const summary = ref<DashboardSummary | null>(null);
  const loading = ref(false);

  const onlineNodes = computed(() => nodes.value.filter((n) => n.status === 'ONLINE'));
  const nodeNameMap = computed(() => {
    const m: Record<string, string> = {};
    for (const n of nodes.value) {
      m[n.id] = n.name || n.hostname || n.id;
    }
    return m;
  });

  async function refreshAll() {
    loading.value = true;
    try {
      const [nList, pList, sum] = await Promise.all([
        apiListNodes(),
        apiListProcesses(),
        apiDashboardSummary(),
      ]);
      nodes.value = nList;
      processes.value = pList;
      summary.value = sum;
    } finally {
      loading.value = false;
    }
  }

  async function refreshNodes() {
    nodes.value = await apiListNodes();
    recomputeSummary();
  }

  async function refreshProcesses() {
    processes.value = await apiListProcesses();
    recomputeSummary();
  }

  function applyNodeOnline(node: NodeItem) {
    const idx = nodes.value.findIndex((n) => n.id === node.id);
    if (idx >= 0) {
      nodes.value[idx] = { ...nodes.value[idx], ...node, status: 'ONLINE' };
    } else {
      nodes.value.unshift(node);
    }
    recomputeSummary();
  }

  function applyNodeOffline(payload: { node_id: string; last_heartbeat_at?: number }) {
    const n = nodes.value.find((item) => item.id === payload.node_id);
    if (n) {
      n.status = 'OFFLINE';
      if (payload.last_heartbeat_at) n.last_heartbeat_at = payload.last_heartbeat_at;
    }
    recomputeSummary();
  }

  function applyHeartbeat(payload: {
    node_id: string;
    last_heartbeat: number;
    agent_rss_bytes?: number;
    load1?: number;
    running_procs?: number;
    agent_uptime_sec?: number;
  }) {
    const n = nodes.value.find((item) => item.id === payload.node_id);
    if (!n) return;
    n.status = 'ONLINE';
    n.last_heartbeat_at = payload.last_heartbeat;
    n.metrics = {
      collected_at_ms: n.metrics?.collected_at_ms ?? payload.last_heartbeat,
      cpu_usage_pct: n.metrics?.cpu_usage_pct ?? 0,
      mem_usage_pct: n.metrics?.mem_usage_pct ?? 0,
      mem_used_bytes: n.metrics?.mem_used_bytes ?? 0,
      disk_usage_pct: n.metrics?.disk_usage_pct ?? 0,
      disk_used_bytes: n.metrics?.disk_used_bytes ?? 0,
      load1: payload.load1 ?? n.metrics?.load1 ?? 0,
      load5: n.metrics?.load5 ?? 0,
      load15: n.metrics?.load15 ?? 0,
      net_rx_bytes_sec: n.metrics?.net_rx_bytes_sec ?? 0,
      net_tx_bytes_sec: n.metrics?.net_tx_bytes_sec ?? 0,
      agent_rss_bytes: payload.agent_rss_bytes ?? n.metrics?.agent_rss_bytes ?? 0,
      running_procs: payload.running_procs ?? n.metrics?.running_procs ?? 0,
      agent_uptime_sec: payload.agent_uptime_sec ?? n.metrics?.agent_uptime_sec ?? 0,
    };
    recomputeSummary();
  }

  function applyMetrics(payload: {
    node_id: string;
    metrics: NodeMetrics;
    processes?: NodeProcess[];
  }) {
    const n = nodes.value.find((item) => item.id === payload.node_id);
    if (n) {
      n.metrics = {
        ...(n.metrics || {}),
        ...payload.metrics,
        agent_rss_bytes: payload.metrics.agent_rss_bytes || n.metrics?.agent_rss_bytes || 0,
        agent_uptime_sec: payload.metrics.agent_uptime_sec || n.metrics?.agent_uptime_sec || 0,
      };
    }
    if (Array.isArray(payload.processes)) {
      applyProcessesUpdated({ node_id: payload.node_id, processes: payload.processes });
    } else {
      recomputeSummary();
    }
  }

  function applyProcessesUpdated(payload: { node_id: string; processes: NodeProcess[] }) {
    const others = processes.value.filter((p) => p.node_id !== payload.node_id);
    processes.value = [...others, ...payload.processes];
    recomputeSummary();
  }

  function recomputeSummary() {
    const totalNodes = nodes.value.length;
    const online = nodes.value.filter((n) => n.status === 'ONLINE').length;
    const offline = totalNodes - online;

    let cpuSum = 0;
    let memSum = 0;
    let diskSum = 0;
    let metricCnt = 0;
    for (const n of nodes.value) {
      if (n.metrics) {
        cpuSum += n.metrics.cpu_usage_pct || 0;
        memSum += n.metrics.mem_usage_pct || 0;
        diskSum += n.metrics.disk_usage_pct || 0;
        metricCnt++;
      }
    }

    let running = 0;
    let fatal = 0;
    let stopped = 0;
    for (const p of processes.value) {
      if (p.state === 'RUNNING') running++;
      else if (p.state === 'FATAL' || p.state === 'BACKOFF') fatal++;
      else stopped++;
    }

    summary.value = {
      nodes: { total: totalNodes, online, offline },
      processes: { total: processes.value.length, running, fatal, stopped },
      cluster_metrics: {
        avg_cpu_pct: metricCnt > 0 ? cpuSum / metricCnt : 0,
        avg_mem_pct: metricCnt > 0 ? memSum / metricCnt : 0,
        avg_disk_pct: metricCnt > 0 ? diskSum / metricCnt : 0,
      },
      active_log_streams: summary.value?.active_log_streams ?? 0,
      recent_tasks: summary.value?.recent_tasks ?? [],
      center_version: summary.value?.center_version ?? 'dev',
    };
  }

  return {
    nodes,
    processes,
    summary,
    loading,
    onlineNodes,
    nodeNameMap,
    refreshAll,
    refreshNodes,
    refreshProcesses,
    applyNodeOnline,
    applyNodeOffline,
    applyHeartbeat,
    applyMetrics,
    applyProcessesUpdated,
  };
});
