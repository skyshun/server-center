<script setup lang="ts">
import { computed, h, onMounted, reactive, ref } from 'vue';
import { useRoute } from 'vue-router';
import {
  NButton,
  NCard,
  NDataTable,
  NDrawer,
  NDrawerContent,
  NForm,
  NFormItem,
  NInput,
  NModal,
  NSelect,
  NSpace,
  NTag,
  useMessage,
  type DataTableColumns,
} from 'naive-ui';
import { apiDeployProcessConfig, apiProcessAction, type NodeProcess } from '@/api/client';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';
import LogTerminal from '@/components/LogTerminal.vue';

const route = useRoute();
const message = useMessage();
const nodesStore = useNodesStore();
const tasksStore = useTasksStore();

const selectedNodeId = ref<string | null>(
  typeof route.query.node_id === 'string' ? route.query.node_id : null
);
const stateFilter = ref<string | null>(null);
const keyword = ref('');

// Log drawer state
const logDrawerOpen = ref(false);
const activeLogTarget = ref<{
  nodeId: string;
  driver: string;
  program: string;
  title: string;
} | null>(null);

// Deploy config modal state
const configModalOpen = ref(false);
const deployingConfig = ref(false);
const configForm = reactive({
  nodeIds: [] as string[],
  driver: 'mock',
  fileName: 'demo-worker.conf',
  content: `[program:demo-worker]
command=/usr/bin/env python3 worker.py
numprocs=1
autostart=true
autorestart=true
stdout_logfile=/var/log/supervisor/demo-worker.out.log
stderr_logfile=/var/log/supervisor/demo-worker.err.log
`,
});

const nodeOptions = computed(() =>
  nodesStore.nodes.map((n) => ({
    label: `${n.name || n.hostname} (${n.status})`,
    value: n.id,
  }))
);

const filteredProcesses = computed(() => {
  return nodesStore.processes.filter((p) => {
    if (selectedNodeId.value && p.node_id !== selectedNodeId.value) return false;
    if (stateFilter.value && p.state !== stateFilter.value) return false;
    if (keyword.value.trim()) {
      const kw = keyword.value.trim().toLowerCase();
      const hay = `${p.name} ${p.group_name} ${p.driver} ${p.description}`.toLowerCase();
      if (!hay.includes(kw)) return false;
    }
    return true;
  });
});

function fullProgramName(p: NodeProcess): string {
  if (!p.group_name || p.name.startsWith(`${p.group_name}:`)) return p.name;
  return `${p.group_name}:${p.name}`;
}

function stateTagType(state: string): 'success' | 'warning' | 'error' | 'default' | 'info' {
  switch (state) {
    case 'RUNNING':
      return 'success';
    case 'STARTING':
    case 'STOPPING':
      return 'info';
    case 'BACKOFF':
      return 'warning';
    case 'FATAL':
      return 'error';
    default:
      return 'default';
  }
}

async function runAction(proc: NodeProcess, action: 'start' | 'stop' | 'restart') {
  try {
    const task = await apiProcessAction({
      node_ids: [proc.node_id],
      driver: proc.driver,
      program_name: fullProgramName(proc),
      action,
    });
    tasksStore.trackTask(task, true);
    message.info(`已下发异步任务 ${action.toUpperCase()} -> ${fullProgramName(proc)}`);
  } catch (err: unknown) {
    message.error((err as Error)?.message || '指令派发失败');
  }
}

async function handleReloadSelectedNode() {
  const targets = selectedNodeId.value
    ? [selectedNodeId.value]
    : nodesStore.onlineNodes.map((n) => n.id);
  if (targets.length === 0) {
    message.warning('当前无在线节点可执行重载');
    return;
  }
  try {
    const firstProc = filteredProcesses.value[0];
    const task = await apiProcessAction({
      node_ids: targets,
      driver: firstProc?.driver || '',
      action: 'reload',
    });
    tasksStore.trackTask(task, true);
    message.info(`已对 ${targets.length} 台节点下发配置重载任务`);
  } catch (err: unknown) {
    message.error((err as Error)?.message || '重载下发失败');
  }
}

function openLogDrawer(proc: NodeProcess) {
  const prog = fullProgramName(proc);
  const nodeLabel = nodesStore.nodeNameMap[proc.node_id] || proc.node_id;
  activeLogTarget.value = {
    nodeId: proc.node_id,
    driver: proc.driver,
    program: prog,
    title: `${nodeLabel} · ${prog}`,
  };
  logDrawerOpen.value = true;
}

function openConfigModal() {
  if (configForm.nodeIds.length === 0) {
    if (selectedNodeId.value) {
      configForm.nodeIds = [selectedNodeId.value];
    } else if (nodesStore.onlineNodes.length > 0) {
      configForm.nodeIds = [nodesStore.onlineNodes[0].id];
    }
  }
  const sampleNode = nodesStore.nodes.find((n) => n.id === configForm.nodeIds[0]);
  if (sampleNode?.drivers?.length) {
    configForm.driver = sampleNode.drivers[0];
  }
  configModalOpen.value = true;
}

async function handleDeployConfig() {
  if (configForm.nodeIds.length === 0) {
    message.warning('请至少选择一个目标节点');
    return;
  }
  if (!configForm.fileName.trim() || !configForm.content.trim()) {
    message.warning('请填写配置文件名和配置正文');
    return;
  }
  deployingConfig.value = true;
  try {
    const res = await apiDeployProcessConfig({
      node_ids: configForm.nodeIds,
      driver: configForm.driver,
      file_name: configForm.fileName.trim(),
      content: configForm.content,
    });
    configModalOpen.value = false;
    tasksStore.trackTask(res.task, true);
    message.success(`配置 ${res.config.file_name} (v${res.config.version}) 已异步下发并触发重载`);
  } catch (err: unknown) {
    message.error((err as Error)?.message || '配置下发失败');
  } finally {
    deployingConfig.value = false;
  }
}

const columns: DataTableColumns<NodeProcess> = [
  {
    title: '节点',
    key: 'node_id',
    width: 150,
    render: (row) =>
      h('span', { style: 'font-weight:500' }, nodesStore.nodeNameMap[row.node_id] || row.node_id),
  },
  {
    title: '进程 / 分组',
    key: 'name',
    render: (row) =>
      h('div', [
        h('div', { class: 'mono', style: 'font-weight:600;font-size:13px' }, fullProgramName(row)),
        h('div', { style: 'font-size:11px;color:#64748b' }, row.description || '-'),
      ]),
  },
  {
    title: '驱动',
    key: 'driver',
    width: 96,
    render: (row) => h(NTag, { size: 'tiny', bordered: false }, { default: () => row.driver }),
  },
  {
    title: '状态',
    key: 'state',
    width: 100,
    render: (row) =>
      h(NTag, { size: 'small', type: stateTagType(row.state) }, { default: () => row.state }),
  },
  {
    title: 'PID / 运行时长',
    key: 'pid',
    width: 140,
    render: (row) =>
      h(
        'span',
        { class: 'mono tabular-nums', style: 'font-size:12px;color:#94a3b8' },
        row.pid > 0 ? `PID ${row.pid} · ${row.uptime_sec}s` : '-'
      ),
  },
  {
    title: '操作',
    key: 'actions',
    width: 270,
    render: (row) =>
      h(
        NSpace,
        { size: 6 },
        {
          default: () => [
            h(
              NButton,
              {
                size: 'tiny',
                type: 'success',
                secondary: true,
                disabled: row.state === 'RUNNING',
                onClick: () => runAction(row, 'start'),
              },
              { default: () => '启动' }
            ),
            h(
              NButton,
              {
                size: 'tiny',
                type: 'warning',
                secondary: true,
                disabled: row.state !== 'RUNNING',
                onClick: () => runAction(row, 'stop'),
              },
              { default: () => '停止' }
            ),
            h(
              NButton,
              {
                size: 'tiny',
                type: 'info',
                secondary: true,
                onClick: () => runAction(row, 'restart'),
              },
              { default: () => '重启' }
            ),
            h(
              NButton,
              { size: 'tiny', type: 'primary', ghost: true, onClick: () => openLogDrawer(row) },
              { default: () => '实时日志' }
            ),
          ],
        }
      ),
  },
];

onMounted(() => {
  void nodesStore.refreshAll();
});
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">Supervisor 进程管控与实时日志</h2>
        <p class="page-subtitle">
          零端口 Unix Socket 远程启停、沙箱化配置下发重载、多端引用计数实时日志流
        </p>
      </div>
      <NSpace>
        <NButton size="small" secondary @click="nodesStore.refreshProcesses()">刷新列表</NButton>
        <NButton size="small" secondary @click="handleReloadSelectedNode"
          >重载配置 (Reload)</NButton
        >
        <NButton size="small" type="primary" @click="openConfigModal">下发托管配置</NButton>
      </NSpace>
    </div>

    <NCard size="small">
      <NSpace style="margin-bottom: 14px" align="center">
        <NSelect
          v-model:value="selectedNodeId"
          clearable
          placeholder="按节点筛选"
          style="width: 220px"
          :options="nodeOptions"
        />
        <NSelect
          v-model:value="stateFilter"
          clearable
          placeholder="按状态筛选"
          style="width: 140px"
          :options="[
            { label: 'RUNNING', value: 'RUNNING' },
            { label: 'STOPPED', value: 'STOPPED' },
            { label: 'FATAL', value: 'FATAL' },
            { label: 'BACKOFF', value: 'BACKOFF' },
          ]"
        />
        <NInput
          v-model:value="keyword"
          clearable
          placeholder="搜索进程名 / 分组 / 描述..."
          style="width: 240px"
        />
      </NSpace>

      <NDataTable
        :columns="columns"
        :data="filteredProcesses"
        :row-key="(r: NodeProcess) => `${r.node_id}:${r.driver}:${r.name}`"
        size="small"
      />
    </NCard>

    <NModal
      v-model:show="configModalOpen"
      preset="card"
      title="下发 Supervisor 托管配置并自动重载"
      style="width: 640px"
    >
      <NForm label-placement="top">
        <NFormItem label="目标节点">
          <NSelect
            v-model:value="configForm.nodeIds"
            multiple
            :options="nodeOptions"
            placeholder="选择一台或多台节点"
          />
        </NFormItem>
        <div style="display: grid; grid-template-columns: 160px 1fr; gap: 12px">
          <NFormItem label="驱动类型">
            <NSelect
              v-model:value="configForm.driver"
              :options="[
                { label: 'supervisor', value: 'supervisor' },
                { label: 'mock', value: 'mock' },
              ]"
            />
          </NFormItem>
          <NFormItem label="配置文件名（仅允许 .conf / .ini，禁止路径穿越）">
            <NInput
              v-model:value="configForm.fileName"
              class="mono"
              placeholder="order-worker.conf"
            />
          </NFormItem>
        </div>
        <NFormItem label="配置正文（INI）">
          <NInput v-model:value="configForm.content" type="textarea" :rows="10" class="mono" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="configModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="deployingConfig" @click="handleDeployConfig"
            >原子写入并 Reload</NButton
          >
        </NSpace>
      </template>
    </NModal>

    <NDrawer v-model:show="logDrawerOpen" :width="860" placement="right" :destroy-on-close="true">
      <NDrawerContent :title="`实时日志终端 · ${activeLogTarget?.title || ''}`" closable>
        <LogTerminal
          v-if="logDrawerOpen && activeLogTarget"
          :node-id="activeLogTarget.nodeId"
          :driver="activeLogTarget.driver"
          :program="activeLogTarget.program"
        />
      </NDrawerContent>
    </NDrawer>
  </div>
</template>
