<script setup lang="ts">
import { computed, onMounted } from 'vue';
import { useRouter } from 'vue-router';
import {
  NButton,
  NCard,
  NEmpty,
  NGrid,
  NGridItem,
  NProgress,
  NSpace,
  NStatistic,
  NTag,
} from 'naive-ui';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';

const router = useRouter();
const nodesStore = useNodesStore();
const tasksStore = useTasksStore();

onMounted(() => {
  void nodesStore.refreshAll();
  void tasksStore.refreshTasks(15);
});

const summary = computed(() => nodesStore.summary);

const onlineRatio = computed(() => {
  const total = summary.value?.nodes.total ?? 0;
  if (total === 0) return 0;
  return Math.round(((summary.value?.nodes.online ?? 0) / total) * 100);
});

function formatMB(bytes?: number): string {
  if (!bytes) return '0 MB';
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

function formatRate(bps?: number): string {
  if (!bps) return '0 B/s';
  if (bps < 1024) return `${bps} B/s`;
  if (bps < 1024 * 1024) return `${(bps / 1024).toFixed(1)} KB/s`;
  return `${(bps / (1024 * 1024)).toFixed(2)} MB/s`;
}

function pctStatus(pct: number): 'success' | 'warning' | 'error' {
  if (pct >= 85) return 'error';
  if (pct >= 70) return 'warning';
  return 'success';
}
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">资产监控大盘</h2>
        <p class="page-subtitle">
          实时聚合全部节点心跳、集群资源水位、常驻进程健康态与异步操作动态
        </p>
      </div>
      <NSpace>
        <NButton
          size="small"
          secondary
          :loading="nodesStore.loading"
          @click="nodesStore.refreshAll()"
        >
          刷新全量快照
        </NButton>
        <NButton size="small" type="primary" @click="router.push('/nodes')"> 接入新节点 </NButton>
      </NSpace>
    </div>

    <NGrid cols="1 s:2 m:4" responsive="screen" :x-gap="14" :y-gap="14" style="margin-bottom: 18px">
      <NGridItem>
        <NCard size="small" class="kpi-card">
          <NStatistic label="节点存活率" :value="`${onlineRatio}%`" class="tabular-nums">
            <template #suffix>
              <span class="kpi-sub">
                {{ summary?.nodes.online ?? 0 }} 在线 / {{ summary?.nodes.offline ?? 0 }} 离线
              </span>
            </template>
          </NStatistic>
        </NCard>
      </NGridItem>

      <NGridItem>
        <NCard size="small" class="kpi-card">
          <NStatistic
            label="托管进程运行数"
            :value="summary?.processes.running ?? 0"
            class="tabular-nums"
          >
            <template #suffix>
              <span class="kpi-sub">
                共 {{ summary?.processes.total ?? 0 }} · 异常 {{ summary?.processes.fatal ?? 0 }}
              </span>
            </template>
          </NStatistic>
        </NCard>
      </NGridItem>

      <NGridItem>
        <NCard size="small" class="kpi-card">
          <NStatistic
            label="集群平均 CPU / 内存"
            :value="`${(summary?.cluster_metrics.avg_cpu_pct ?? 0).toFixed(1)}%`"
            class="tabular-nums"
          >
            <template #suffix>
              <span class="kpi-sub">
                MEM {{ (summary?.cluster_metrics.avg_mem_pct ?? 0).toFixed(1) }}%
              </span>
            </template>
          </NStatistic>
        </NCard>
      </NGridItem>

      <NGridItem>
        <NCard size="small" class="kpi-card">
          <NStatistic label="进行中异步任务" :value="tasksStore.activeCount" class="tabular-nums">
            <template #suffix>
              <span class="kpi-sub">近期总单 {{ tasksStore.tasks.length }}</span>
            </template>
          </NStatistic>
        </NCard>
      </NGridItem>
    </NGrid>

    <NGrid cols="1 l:3" responsive="screen" :x-gap="16" :y-gap="16">
      <NGridItem span="1 l:2">
        <NCard title="实时节点健康矩阵" size="small">
          <template #header-extra>
            <NButton text type="primary" size="small" @click="router.push('/nodes')"
              >查看全部</NButton
            >
          </template>

          <NEmpty
            v-if="nodesStore.nodes.length === 0"
            description="暂无接入节点，请前往「节点资产与接入」生成令牌并启动 Agent"
          />

          <NGrid v-else cols="1 m:2" responsive="screen" :x-gap="12" :y-gap="12">
            <NGridItem v-for="node in nodesStore.nodes" :key="node.id">
              <div class="node-tile">
                <div class="node-tile-head">
                  <div>
                    <div class="node-name">{{ node.name || node.hostname }}</div>
                    <div class="node-ip mono">
                      {{ node.primary_ip }} · {{ node.os_info.os }}/{{ node.os_info.arch }}
                    </div>
                  </div>
                  <NTag :type="node.status === 'ONLINE' ? 'success' : 'error'" size="small">
                    {{ node.status }}
                  </NTag>
                </div>

                <div class="metric-row">
                  <span>CPU</span>
                  <NProgress
                    type="line"
                    :percentage="Math.round(node.metrics?.cpu_usage_pct ?? 0)"
                    :status="pctStatus(node.metrics?.cpu_usage_pct ?? 0)"
                    :show-indicator="true"
                  />
                </div>
                <div class="metric-row">
                  <span>MEM</span>
                  <NProgress
                    type="line"
                    :percentage="Math.round(node.metrics?.mem_usage_pct ?? 0)"
                    :status="pctStatus(node.metrics?.mem_usage_pct ?? 0)"
                    :show-indicator="true"
                  />
                </div>
                <div class="metric-row">
                  <span>DISK</span>
                  <NProgress
                    type="line"
                    :percentage="Math.round(node.metrics?.disk_usage_pct ?? 0)"
                    :status="pctStatus(node.metrics?.disk_usage_pct ?? 0)"
                    :show-indicator="true"
                  />
                </div>

                <div class="node-tile-foot mono tabular-nums">
                  <span>Load1: {{ (node.metrics?.load1 ?? 0).toFixed(2) }}</span>
                  <span>RSS: {{ formatMB(node.metrics?.agent_rss_bytes) }}</span>
                  <span>↓{{ formatRate(node.metrics?.net_rx_bytes_sec) }}</span>
                </div>
              </div>
            </NGridItem>
          </NGrid>
        </NCard>
      </NGridItem>

      <NGridItem>
        <NCard title="近期异步操作动态" size="small">
          <template #header-extra>
            <NButton text type="primary" size="small" @click="tasksStore.drawerOpen = true"
              >展开抽屉</NButton
            >
          </template>

          <NEmpty v-if="tasksStore.tasks.length === 0" description="暂无异步控制记录" />
          <div v-else class="recent-task-list">
            <div
              v-for="task in tasksStore.tasks.slice(0, 8)"
              :key="task.task_id"
              class="recent-task-item"
            >
              <div class="rt-top">
                <span class="rt-title">{{ task.title }}</span>
                <NTag
                  size="tiny"
                  :type="
                    task.status === 'SUCCEEDED'
                      ? 'success'
                      : task.status === 'RUNNING'
                        ? 'info'
                        : 'error'
                  "
                >
                  {{ task.status }}
                </NTag>
              </div>
              <div class="rt-meta mono tabular-nums">
                成功 {{ task.success_count }}/{{ task.total_count }} · {{ task.operator_id }}
              </div>
            </div>
          </div>
        </NCard>
      </NGridItem>
    </NGrid>
  </div>
</template>

<style scoped>
.kpi-card {
  background: #111827;
}

.kpi-sub {
  font-size: 12px;
  color: #94a3b8;
  margin-left: 6px;
}

.node-tile {
  padding: 12px 14px;
  border-radius: 8px;
  background: #0f172a;
  border: 1px solid #1f2937;
}

.node-tile-head {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  margin-bottom: 10px;
}

.node-name {
  font-weight: 600;
  font-size: 14px;
}

.node-ip {
  font-size: 12px;
  color: #64748b;
  margin-top: 2px;
}

.metric-row {
  display: grid;
  grid-template-columns: 38px 1fr;
  align-items: center;
  gap: 8px;
  margin-bottom: 6px;
  font-size: 11px;
  color: #94a3b8;
}

.node-tile-foot {
  margin-top: 8px;
  padding-top: 8px;
  border-top: 1px solid #1e293b;
  display: flex;
  justify-content: space-between;
  font-size: 11px;
  color: #94a3b8;
}

.recent-task-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.recent-task-item {
  padding: 8px 10px;
  border-radius: 6px;
  background: #0f172a;
  border: 1px solid #1f2937;
}

.rt-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
}

.rt-title {
  font-size: 12.5px;
  font-weight: 500;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.rt-meta {
  font-size: 11px;
  color: #64748b;
  margin-top: 4px;
}
</style>
