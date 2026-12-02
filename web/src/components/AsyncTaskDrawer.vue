<script setup lang="ts">
import { NButton, NCard, NDrawer, NDrawerContent, NEmpty, NProgress, NSpace, NTag } from 'naive-ui';
import { useTasksStore } from '@/stores/tasks';
import { useNodesStore } from '@/stores/nodes';
import type { AsyncTask } from '@/api/client';

const tasksStore = useTasksStore();
const nodesStore = useNodesStore();

function statusType(status: string): 'default' | 'info' | 'success' | 'warning' | 'error' {
  switch (status) {
    case 'SUCCEEDED':
      return 'success';
    case 'RUNNING':
      return 'info';
    case 'PARTIAL_FAILED':
      return 'warning';
    case 'FAILED':
    case 'TIMEOUT':
      return 'error';
    default:
      return 'default';
  }
}

function progressPercent(task: AsyncTask): number {
  if (!task.total_count) return 0;
  const done = (task.success_count || 0) + (task.failed_count || 0);
  return Math.min(100, Math.round((done / task.total_count) * 100));
}

function formatTime(iso?: string): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleTimeString();
}
</script>

<template>
  <NDrawer v-model:show="tasksStore.drawerOpen" :width="520" placement="right">
    <NDrawerContent closable>
      <template #header>
        <div
          style="
            display: flex;
            align-items: center;
            justify-content: space-between;
            width: 100%;
            padding-right: 12px;
          "
        >
          <span>全局异步任务进度中心</span>
          <NButton
            size="tiny"
            secondary
            :loading="tasksStore.loading"
            @click="tasksStore.refreshTasks()"
          >
            刷新
          </NButton>
        </div>
      </template>

      <NEmpty
        v-if="tasksStore.tasks.length === 0"
        description="暂无异步控制任务记录"
        style="margin-top: 48px"
      />

      <NSpace v-else vertical :size="12">
        <NCard
          v-for="task in tasksStore.tasks"
          :key="task.task_id"
          size="small"
          :bordered="true"
          class="task-card"
        >
          <div class="task-head">
            <div>
              <div class="task-title">{{ task.title }}</div>
              <div class="task-meta mono">
                {{ task.task_id }} · {{ formatTime(task.created_at) }} · {{ task.operator_id }}
              </div>
            </div>
            <NTag :type="statusType(task.status)" size="small">{{ task.status }}</NTag>
          </div>

          <NProgress
            type="line"
            :percentage="progressPercent(task)"
            :status="
              task.status === 'FAILED' ? 'error' : task.status === 'SUCCEEDED' ? 'success' : 'info'
            "
            :indicator-placement="'inside'"
            style="margin: 10px 0 8px"
          />

          <div class="task-counts tabular-nums">
            总计 {{ task.total_count }} · 成功 {{ task.success_count }} · 失败
            {{ task.failed_count }}
          </div>

          <div v-if="task.items && task.items.length > 0" class="task-items">
            <div v-for="item in task.items" :key="item.command_id" class="task-item-row">
              <div class="task-item-top">
                <span class="mono">{{ nodesStore.nodeNameMap[item.node_id] || item.node_id }}</span>
                <span class="item-target">{{ item.target_name }}</span>
                <NTag :type="statusType(item.status)" size="tiny">{{ item.status }}</NTag>
              </div>
              <div v-if="item.output_text || item.message" class="item-output mono">
                {{ item.output_text || item.message }}
              </div>
            </div>
          </div>
        </NCard>
      </NSpace>
    </NDrawerContent>
  </NDrawer>
</template>

<style scoped>
.task-card {
  background: #0f172a;
}

.task-head {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  gap: 8px;
}

.task-title {
  font-weight: 600;
  font-size: 13px;
  color: #f1f5f9;
}

.task-meta {
  font-size: 11px;
  color: #64748b;
  margin-top: 2px;
}

.task-counts {
  font-size: 12px;
  color: #94a3b8;
}

.task-items {
  margin-top: 10px;
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.task-item-row {
  padding: 6px 8px;
  border-radius: 6px;
  background: #111827;
  border: 1px solid #1f2937;
}

.task-item-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12px;
}

.item-target {
  color: #94a3b8;
  flex: 1;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.item-output {
  margin-top: 4px;
  font-size: 11px;
  color: #cbd5e1;
  word-break: break-all;
}
</style>
