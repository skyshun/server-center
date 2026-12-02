<script setup lang="ts">
import { computed, h, onMounted, onUnmounted, reactive, ref } from 'vue';
import {
  type DataTableColumns,
  NButton,
  NCard,
  NDataTable,
  NDrawer,
  NDrawerContent,
  NForm,
  NFormItem,
  NInput,
  NInputNumber,
  NModal,
  NPopconfirm,
  NSelect,
  NSpace,
  NSwitch,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from 'naive-ui';
import {
  apiCreateCronJob,
  apiDeleteCronJob,
  apiGetCronRun,
  apiKillCronRun,
  apiListCronJobs,
  apiListCronRuns,
  apiToggleCronJob,
  apiTriggerCronJob,
  apiUpdateCronJob,
  type CronJobItem,
  type CronJobPayload,
  type CronJobRunItem,
} from '@/api/client';
import { onRealtimeEvent } from '@/composables/useRealtimeStream';
import { useAuthStore } from '@/stores/auth';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';

const message = useMessage();
const authStore = useAuthStore();
const nodesStore = useNodesStore();
const tasksStore = useTasksStore();

const activeTab = ref<'jobs' | 'runs'>('jobs');
const loadingJobs = ref(false);
const loadingRuns = ref(false);
const globalVersion = ref(0);
const jobs = ref<CronJobItem[]>([]);
const runs = ref<CronJobRunItem[]>([]);
const runsTotal = ref(0);

// Job filters
const jobSearch = ref('');
const jobRouteFilter = ref<string | null>(null);

// Run filters
const runJobFilter = ref<number | null>(null);
const runNodeFilter = ref<string | null>(null);
const runStatusFilter = ref<string | null>(null);
const runTriggerFilter = ref<string | null>(null);

// Output drawer
const runDrawerOpen = ref(false);
const activeRun = ref<CronJobRunItem | null>(null);

// Create / Edit modal
const modalOpen = ref(false);
const saving = ref(false);
const editingId = ref<number | null>(null);

const form: any = reactive({
  name: '' as string,
  group_name: 'default',
  cron_expr: '0 */5 * * * *',
  job_type: 'SHELL',
  command: '' as string,
  http_method: 'GET',
  httpHeadersText: '',
  http_body: '',
  work_dir: '',
  run_as_user: '',
  envText: '',
  route_strategy: 'SPECIFIED',
  node_ids: [] as string[],
  labelsText: '',
  pick_strategy: 'least_load',
  concurrency_policy: 'SKIP',
  timeout_sec: 300,
  max_retries: 0,
  retry_interval_sec: 10,
  enabled: true,
});

const jobTypeOptions = [
  { label: 'Shell 命令（默认，宿主机 sh / cmd 执行）', value: 'SHELL' },
  { label: 'HTTP 请求（Agent 直连 GET / POST 接口）', value: 'HTTP' },
];

const httpMethodOptions = [
  { label: 'GET', value: 'GET' },
  { label: 'POST', value: 'POST' },
  { label: 'PUT', value: 'PUT' },
  { label: 'DELETE', value: 'DELETE' },
  { label: 'HEAD', value: 'HEAD' },
];

const canWriteCron = computed(() => authStore.hasPermission('cron:write'));
const canOperateCron = computed(() => authStore.hasPermission('cron:operate'));

const nodeOptions = computed(() =>
  nodesStore.nodes.map((n) => ({
    label: `${n.name || n.hostname} (${n.primary_ip || n.id}) [${n.status}]`,
    value: n.id,
  }))
);

const jobFilterOptions = computed(() =>
  jobs.value.map((j) => ({ label: `#${j.id} ${j.name}`, value: j.id }))
);

const routeStrategyOptions = [
  { label: 'SPECIFIED (指定节点自治)', value: 'SPECIFIED' },
  { label: 'BROADCAST (全匹配节点广播自治)', value: 'BROADCAST' },
  { label: 'RANDOM (中心动态选点调度)', value: 'RANDOM' },
];

const concurrencyOptions = [
  { label: 'SKIP (前序未结束跳过)', value: 'SKIP' },
  { label: 'PARALLEL (允许并发执行)', value: 'PARALLEL' },
  { label: 'REPLACE (强杀前序后启动)', value: 'REPLACE' },
];

const pickStrategyOptions = [
  { label: 'least_load (最低负载优先)', value: 'least_load' },
  { label: 'random (随机均衡)', value: 'random' },
];

const cronPresets = [
  { label: '每 10 秒', expr: '*/10 * * * * *' },
  { label: '每分钟', expr: '0 * * * * *' },
  { label: '每 5 分钟', expr: '0 */5 * * * *' },
  { label: '每日 02:00', expr: '0 0 2 * * *' },
];

function parseKVText(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of raw.split(/\r?\n|,/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const idx = trimmed.indexOf('=');
    if (idx > 0) {
      const k = trimmed.slice(0, idx).trim();
      const v = trimmed.slice(idx + 1).trim();
      if (k) out[k] = v;
    }
  }
  return out;
}

function parseHeadersText(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const sepIdx = trimmed.includes(':') ? trimmed.indexOf(':') : trimmed.indexOf('=');
    if (sepIdx > 0) {
      const k = trimmed.slice(0, sepIdx).trim();
      const v = trimmed.slice(sepIdx + 1).trim();
      if (k) out[k] = v;
    }
  }
  return out;
}

function formatHeadersText(map?: Record<string, string>): string {
  if (!map) return '';
  return Object.entries(map)
    .map(([k, v]) => `${k}: ${v}`)
    .join('\n');
}

function formatKVText(map?: Record<string, string>): string {
  if (!map) return '';
  return Object.entries(map)
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
}

function formatMs(ms: number): string {
  if (!ms) return '-';
  return new Date(ms).toLocaleString();
}

function runStatusType(st: string): 'success' | 'error' | 'warning' | 'info' | 'default' {
  switch (st) {
    case 'SUCCEEDED':
      return 'success';
    case 'FAILED':
    case 'TIMEOUT':
      return 'error';
    case 'RUNNING':
      return 'info';
    case 'KILLED':
    case 'SKIPPED':
      return 'warning';
    default:
      return 'default';
  }
}

function routeTagType(r: string): 'info' | 'success' | 'warning' {
  if (r === 'RANDOM') return 'warning';
  if (r === 'BROADCAST') return 'success';
  return 'info';
}

function selectorSummary(job: CronJobItem): string {
  const parts: string[] = [];
  const ids = job.node_selector?.node_ids ?? [];
  const labels = job.node_selector?.labels ?? {};
  if (ids.length > 0) parts.push(`${ids.length} 台节点`);
  const lblPairs = Object.entries(labels).map(([k, v]) => `${k}=${v}`);
  if (lblPairs.length > 0) parts.push(lblPairs.join(', '));
  if (parts.length === 0) return '全部匹配节点';
  return parts.join(' | ');
}

async function fetchJobs() {
  loadingJobs.value = true;
  try {
    const res = await apiListCronJobs({
      route_strategy: jobRouteFilter.value || undefined,
      q: jobSearch.value.trim() || undefined,
    });
    jobs.value = res.items ?? [];
    globalVersion.value = res.global_version ?? 0;
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载定时任务列表失败');
  } finally {
    loadingJobs.value = false;
  }
}

async function fetchRuns() {
  loadingRuns.value = true;
  try {
    const res = await apiListCronRuns({
      job_id: runJobFilter.value || undefined,
      node_id: runNodeFilter.value || undefined,
      status: runStatusFilter.value || undefined,
      trigger_type: runTriggerFilter.value || undefined,
      limit: 100,
    });
    runs.value = res.items ?? [];
    runsTotal.value = res.total ?? 0;
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载执行历史失败');
  } finally {
    loadingRuns.value = false;
  }
}

function openCreateModal() {
  editingId.value = null;
  Object.assign(form, {
    name: '',
    group_name: 'default',
    cron_expr: '0 */5 * * * *',
    job_type: 'SHELL',
    command: '',
    http_method: 'GET',
    httpHeadersText: '',
    http_body: '',
    work_dir: '',
    run_as_user: '',
    envText: '',
    route_strategy: 'SPECIFIED',
    node_ids: [],
    labelsText: '',
    pick_strategy: 'least_load',
    concurrency_policy: 'SKIP',
    timeout_sec: 300,
    max_retries: 0,
    retry_interval_sec: 10,
    enabled: true,
  });
  modalOpen.value = true;
}

function openEditModal(job: CronJobItem) {
  editingId.value = job.id;
  Object.assign(form, {
    name: job.name,
    group_name: job.group_name || 'default',
    cron_expr: job.cron_expr,
    job_type: job.job_type || 'SHELL',
    command: job.command,
    http_method: job.http_method || 'GET',
    httpHeadersText: formatHeadersText(job.http_headers),
    http_body: job.http_body || '',
    work_dir: job.work_dir || '',
    run_as_user: job.run_as_user || '',
    envText: formatKVText(job.env),
    route_strategy: job.route_strategy || 'SPECIFIED',
    node_ids: [...(job.node_selector?.node_ids ?? [])],
    labelsText: formatKVText(job.node_selector?.labels),
    pick_strategy: job.node_selector?.pick_strategy || 'least_load',
    concurrency_policy: job.concurrency_policy || 'SKIP',
    timeout_sec: job.timeout_sec ?? 300,
    max_retries: job.max_retries ?? 0,
    retry_interval_sec: job.retry_interval_sec ?? 10,
    enabled: job.enabled,
  });
  modalOpen.value = true;
}

async function handleSaveJob() {
  if (!form.name.trim() || !form.cron_expr.trim() || !form.command.trim()) {
    message.warning(
      form.job_type === 'HTTP'
        ? '请填写任务名称、秒级 Cron 表达式和目标接口 URL'
        : '请填写任务名称、秒级 Cron 表达式和执行命令'
    );
    return;
  }
  const payload: CronJobPayload = {
    name: form.name.trim(),
    group_name: form.group_name.trim() || 'default',
    cron_expr: form.cron_expr.trim(),
    job_type: form.job_type,
    command: form.command.trim(),
    http_method: form.job_type === 'HTTP' ? form.http_method : undefined,
    http_headers: form.job_type === 'HTTP' ? parseHeadersText(form.httpHeadersText) : undefined,
    http_body: form.job_type === 'HTTP' ? form.http_body : undefined,
    work_dir: form.job_type === 'SHELL' ? form.work_dir.trim() : '',
    run_as_user: form.job_type === 'SHELL' ? form.run_as_user.trim() : '',
    env: form.job_type === 'SHELL' ? parseKVText(form.envText) : {},
    route_strategy: form.route_strategy,
    node_selector: {
      node_ids: form.node_ids,
      labels: parseKVText(form.labelsText),
      pick_strategy: form.route_strategy === 'RANDOM' ? form.pick_strategy : undefined,
    },
    concurrency_policy: form.concurrency_policy,
    timeout_sec: form.timeout_sec,
    max_retries: form.max_retries,
    retry_interval_sec: form.retry_interval_sec,
    enabled: form.enabled,
  };

  saving.value = true;
  try {
    if (editingId.value) {
      await apiUpdateCronJob(editingId.value, payload);
      message.success('定时任务已更新并推送至在线节点');
    } else {
      await apiCreateCronJob(payload);
      message.success('定时任务已创建并同步快照');
    }
    modalOpen.value = false;
    await fetchJobs();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '保存定时任务失败');
  } finally {
    saving.value = false;
  }
}

async function handleToggle(job: CronJobItem, enabled: boolean) {
  try {
    await apiToggleCronJob(job.id, enabled);
    job.enabled = enabled;
    message.success(enabled ? `任务 ${job.name} 已启用` : `任务 ${job.name} 已停用`);
    await fetchJobs();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '切换启停状态失败');
  }
}

async function handleTrigger(job: CronJobItem) {
  try {
    const res = await apiTriggerCronJob(job.id);
    if (res.task) tasksStore.upsertTask(res.task);
    message.success(`已向 ${res.runs.length} 台在线节点下发立即执行指令`);
    void fetchRuns();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '触发执行失败');
  }
}

async function handleDelete(job: CronJobItem) {
  try {
    await apiDeleteCronJob(job.id);
    message.success(`已删除任务 ${job.name}`);
    await fetchJobs();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '删除失败');
  }
}

async function openRunOutput(row: CronJobRunItem) {
  activeRun.value = row;
  runDrawerOpen.value = true;
  try {
    activeRun.value = await apiGetCronRun(row.run_uuid);
  } catch {
    // Keep row fallback
  }
}

async function handleKillRun(row: CronJobRunItem) {
  try {
    const task = await apiKillCronRun(row.run_uuid, row.node_id);
    if (task) tasksStore.upsertTask(task);
    message.warning(`已下发强杀指令 (-pgid) -> ${row.run_uuid}`);
  } catch (err: any) {
    message.error(err?.response?.data?.error || '远程强杀失败');
  }
}

function viewJobHistory(job: CronJobItem) {
  runJobFilter.value = job.id;
  activeTab.value = 'runs';
  void fetchRuns();
}

const jobColumns = computed<DataTableColumns<CronJobItem>>(() => [
  { title: '任务ID', key: 'id', width: 72, className: 'tabular-nums' },
  {
    title: '任务名称 / 分组',
    key: 'name',
    minWidth: 220,
    render: (row) =>
      h('div', [
        h('div', { style: 'font-weight: 600' }, row.name),
        h(
          'div',
          { style: 'font-size: 12px; color: #94a3b8; margin-top: 2px' },
          `${row.group_name} · ${row.command}`
        ),
      ]),
  },
  {
    title: '执行方式',
    key: 'job_type',
    width: 116,
    render: (row) => {
      const isHTTP = row.job_type === 'HTTP';
      const label = isHTTP ? `HTTP ${row.http_method || 'GET'}` : 'SHELL';
      return h(
        NTag,
        { size: 'small', type: isHTTP ? 'success' : 'info', bordered: false },
        () => label
      );
    },
  },
  {
    title: '秒级 Cron 表达式',
    key: 'cron_expr',
    width: 155,
    render: (row) => h('span', { class: 'mono', style: 'color: #38bdf8' }, row.cron_expr),
  },
  {
    title: '路由策略与目标',
    key: 'route_strategy',
    minWidth: 190,
    render: (row) =>
      h(NSpace, { vertical: true, size: 2 }, () => [
        h(
          NTag,
          { size: 'small', type: routeTagType(row.route_strategy), bordered: false },
          () => row.route_strategy
        ),
        h('span', { style: 'font-size: 12px; color: #94a3b8' }, selectorSummary(row)),
      ]),
  },
  {
    title: '并发 / 超时 / 重试',
    key: 'policy',
    width: 170,
    render: (row) =>
      h(
        'span',
        { class: 'tabular-nums', style: 'font-size: 12px; color: #cbd5e1' },
        `${row.concurrency_policy} · ${row.timeout_sec}s · 重试${row.max_retries}次`
      ),
  },
  {
    title: '启用',
    key: 'enabled',
    width: 78,
    render: (row) =>
      h(NSwitch, {
        value: row.enabled,
        disabled: !canWriteCron.value,
        onUpdateValue: (val: boolean) => handleToggle(row, val),
      }),
  },
  {
    title: '操作',
    key: 'actions',
    width: 245,
    render: (row) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NButton,
          {
            size: 'tiny',
            type: 'primary',
            secondary: true,
            disabled: !canOperateCron.value,
            onClick: () => handleTrigger(row),
          },
          () => '立即补跑'
        ),
        h(
          NButton,
          { size: 'tiny', secondary: true, onClick: () => viewJobHistory(row) },
          () => '历史'
        ),
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            disabled: !canWriteCron.value,
            onClick: () => openEditModal(row),
          },
          () => '编辑'
        ),
        h(
          NPopconfirm,
          { onPositiveClick: () => handleDelete(row) },
          {
            trigger: () =>
              h(
                NButton,
                { size: 'tiny', type: 'error', quaternary: true, disabled: !canWriteCron.value },
                () => '删除'
              ),
            default: () => `确认删除定时任务「${row.name}」并同步下线吗？`,
          }
        ),
      ]),
  },
]);

const runColumns = computed<DataTableColumns<CronJobRunItem>>(() => [
  {
    title: '执行 ID (run_uuid)',
    key: 'run_uuid',
    width: 170,
    ellipsis: { tooltip: true },
    render: (row) => h('span', { class: 'mono', style: 'font-size: 12px' }, row.run_uuid),
  },
  { title: '任务 ID', key: 'job_id', width: 82, render: (row) => `#${row.job_id}` },
  { title: '执行节点', key: 'node_id', width: 150, ellipsis: { tooltip: true } },
  {
    title: '触发来源',
    key: 'trigger_type',
    width: 130,
    render: (row) =>
      h(
        NTag,
        {
          size: 'small',
          type: row.trigger_type === 'OFFLINE_SYNC' ? 'warning' : 'default',
          bordered: false,
        },
        () => row.trigger_type
      ),
  },
  {
    title: '状态',
    key: 'status',
    width: 112,
    render: (row) =>
      h(
        NTag,
        { size: 'small', type: runStatusType(row.status), bordered: false },
        () => row.status
      ),
  },
  {
    title: '退出码 / 耗时',
    key: 'duration',
    width: 130,
    render: (row) =>
      h('span', { class: 'tabular-nums' }, `exit=${row.exit_code} · ${row.duration_ms}ms`),
  },
  {
    title: '开始时间',
    key: 'started_at_ms',
    width: 175,
    render: (row) => h('span', { class: 'tabular-nums' }, formatMs(row.started_at_ms)),
  },
  {
    title: '操作',
    key: 'actions',
    width: 150,
    render: (row) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NButton,
          { size: 'tiny', secondary: true, onClick: () => openRunOutput(row) },
          () => '查看输出'
        ),
        row.status === 'RUNNING'
          ? h(
              NPopconfirm,
              { onPositiveClick: () => handleKillRun(row) },
              {
                trigger: () =>
                  h(
                    NButton,
                    {
                      size: 'tiny',
                      type: 'error',
                      secondary: true,
                      disabled: !canOperateCron.value,
                    },
                    () => '强杀'
                  ),
                default: () => '确认强杀该运行中任务进程组 (-pgid)？',
              }
            )
          : null,
      ]),
  },
]);

const unsubs: Array<() => void> = [];

onMounted(() => {
  void nodesStore.refreshAll();
  void fetchJobs();
  void fetchRuns();

  unsubs.push(
    onRealtimeEvent('cron.jobs.updated', () => {
      void fetchJobs();
    }),
    onRealtimeEvent('cron.run.updated', (payload) => {
      const updated = payload as CronJobRunItem;
      if (!updated?.run_uuid) return;
      const idx = runs.value.findIndex((r) => r.run_uuid === updated.run_uuid);
      if (idx >= 0) {
        runs.value[idx] = { ...runs.value[idx], ...updated };
      } else if (!runJobFilter.value || runJobFilter.value === updated.job_id) {
        runs.value = [updated, ...runs.value].slice(0, 100);
        runsTotal.value++;
      }
      if (activeRun.value?.run_uuid === updated.run_uuid) {
        activeRun.value = { ...activeRun.value, ...updated };
      }
    }),
    onRealtimeEvent('cron.runs.synced', () => {
      void fetchRuns();
    })
  );
});

onUnmounted(() => {
  for (const off of unsubs) off();
});
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">分布式定时任务中心</h2>
        <p class="page-subtitle">
          秒级 Cron 调度 · SPECIFIED/BROADCAST 离线自治热重载 · RANDOM 在线负载均衡路由 ·
          断网幂等补传
        </p>
      </div>
      <NSpace align="center">
        <NTag type="info" :bordered="false" class="tabular-nums"
          >全局快照版本 v{{ globalVersion }}</NTag
        >
        <NButton secondary @click="activeTab === 'jobs' ? fetchJobs() : fetchRuns()">刷新</NButton>
        <NButton v-if="canWriteCron" type="primary" @click="openCreateModal">新建定时任务</NButton>
      </NSpace>
    </div>

    <NCard :bordered="false">
      <NTabs v-model:value="activeTab" type="line">
        <NTabPane name="jobs" tab="任务编排">
          <NSpace style="margin-bottom: 14px" :size="10">
            <NInput
              v-model:value="jobSearch"
              placeholder="搜索任务名 / 命令 / 分组"
              clearable
              style="width: 240px"
              @keyup.enter="fetchJobs"
            />
            <NSelect
              v-model:value="jobRouteFilter"
              :options="routeStrategyOptions"
              placeholder="路由策略"
              clearable
              style="width: 230px"
              @update:value="fetchJobs"
            />
            <NButton secondary @click="fetchJobs">查询</NButton>
          </NSpace>

          <NDataTable
            :columns="jobColumns"
            :data="jobs"
            :loading="loadingJobs"
            :row-key="(r: CronJobItem) => r.id"
            size="small"
            :scroll-x="1180"
          />
        </NTabPane>

        <NTabPane name="runs" :tab="`执行历史 (${runsTotal})`">
          <NSpace style="margin-bottom: 14px" :size="10">
            <NSelect
              v-model:value="runJobFilter"
              :options="jobFilterOptions"
              placeholder="筛选任务"
              clearable
              filterable
              style="width: 200px"
              @update:value="fetchRuns"
            />
            <NSelect
              v-model:value="runNodeFilter"
              :options="nodeOptions"
              placeholder="筛选节点"
              clearable
              filterable
              style="width: 220px"
              @update:value="fetchRuns"
            />
            <NSelect
              v-model:value="runStatusFilter"
              :options="[
                { label: 'RUNNING', value: 'RUNNING' },
                { label: 'SUCCEEDED', value: 'SUCCEEDED' },
                { label: 'FAILED', value: 'FAILED' },
                { label: 'TIMEOUT', value: 'TIMEOUT' },
                { label: 'KILLED', value: 'KILLED' },
                { label: 'SKIPPED', value: 'SKIPPED' },
              ]"
              placeholder="执行状态"
              clearable
              style="width: 140px"
              @update:value="fetchRuns"
            />
            <NSelect
              v-model:value="runTriggerFilter"
              :options="[
                { label: 'SCHEDULED', value: 'SCHEDULED' },
                { label: 'MANUAL', value: 'MANUAL' },
                { label: 'SCHEDULED_RANDOM', value: 'SCHEDULED_RANDOM' },
                { label: 'RETRY', value: 'RETRY' },
                { label: 'OFFLINE_SYNC', value: 'OFFLINE_SYNC' },
              ]"
              placeholder="触发来源"
              clearable
              style="width: 170px"
              @update:value="fetchRuns"
            />
            <NButton secondary @click="fetchRuns">查询</NButton>
          </NSpace>

          <NDataTable
            :columns="runColumns"
            :data="runs"
            :loading="loadingRuns"
            :row-key="(r: CronJobRunItem) => r.run_uuid"
            size="small"
            :scroll-x="1100"
          />
        </NTabPane>
      </NTabs>
    </NCard>

    <!-- Create / Edit Cron Job Modal -->
    <NModal
      v-model:show="modalOpen"
      preset="card"
      :title="editingId ? `编辑定时任务 #${editingId}` : '新建分布式定时任务'"
      style="width: 720px; max-width: 95vw"
    >
      <NForm label-placement="left" label-width="115">
        <NFormItem label="任务名称" required>
          <NInput v-model:value="form.name" placeholder="例如：订单对账脚本" />
        </NFormItem>
        <NFormItem label="业务分组">
          <NInput v-model:value="form.group_name" placeholder="default" />
        </NFormItem>
        <NFormItem label="秒级 Cron" required>
          <NSpace vertical style="width: 100%" :size="6">
            <NInput
              v-model:value="form.cron_expr"
              class="mono"
              placeholder="6位秒级表达式，如 0 */5 * * * *"
            />
            <NSpace :size="6">
              <NButton
                v-for="p in cronPresets"
                :key="p.expr"
                size="tiny"
                quaternary
                type="info"
                @click="form.cron_expr = p.expr"
              >
                {{ p.label }} ({{ p.expr }})
              </NButton>
            </NSpace>
          </NSpace>
        </NFormItem>
        <NFormItem label="执行模式">
          <NSelect v-model:value="form.job_type" :options="jobTypeOptions" />
        </NFormItem>

        <template v-if="form.job_type === 'HTTP'">
          <NFormItem label="请求方式 / URL" required>
            <NSpace style="width: 100%" :wrap="false">
              <NSelect
                v-model:value="form.http_method"
                :options="httpMethodOptions"
                style="width: 115px"
              />
              <NInput
                v-model:value="form.command"
                class="mono"
                style="flex: 1; min-width: 390px"
                placeholder="https://example.com/api/health"
              />
            </NSpace>
          </NFormItem>
          <NFormItem label="HTTP 请求头">
            <NInput
              v-model:value="form.httpHeadersText"
              type="textarea"
              :rows="2"
              class="mono"
              placeholder="可选，每行 Header-Name: Value（如 Authorization: Bearer xxx）"
            />
          </NFormItem>
          <NFormItem
            v-if="form.http_method === 'POST' || form.http_method === 'PUT'"
            label="请求体 Body"
          >
            <NInput
              v-model:value="form.http_body"
              type="textarea"
              :rows="3"
              class="mono"
              placeholder='可选，支持 JSON（如 {"action":"sync"}），将自动附带 Content-Type: application/json'
            />
          </NFormItem>
        </template>

        <template v-else>
          <NFormItem label="执行命令" required>
            <NInput
              v-model:value="form.command"
              type="textarea"
              :rows="2"
              class="mono"
              placeholder="/usr/bin/php artisan schedule:run（或直接粘贴 http(s):// 接口自动走 HTTP GET）"
            />
          </NFormItem>
          <NFormItem label="工作目录 / 用户">
            <NSpace style="width: 100%">
              <NInput
                v-model:value="form.work_dir"
                placeholder="工作目录（可选）"
                style="width: 310px"
              />
              <NInput
                v-model:value="form.run_as_user"
                placeholder="Linux run_as_user（可选）"
                style="width: 220px"
              />
            </NSpace>
          </NFormItem>
        </template>
        <NFormItem label="路由策略">
          <NSelect v-model:value="form.route_strategy" :options="routeStrategyOptions" />
        </NFormItem>
        <NFormItem v-if="form.route_strategy === 'SPECIFIED'" label="指定目标节点">
          <NSelect
            v-model:value="form.node_ids"
            :options="nodeOptions"
            multiple
            filterable
            placeholder="选择执行节点"
          />
        </NFormItem>
        <NFormItem label="标签选择器">
          <NInput
            v-model:value="form.labelsText"
            type="textarea"
            :rows="2"
            class="mono"
            placeholder="每行 key=value（如 env=prod），BROADCAST/RANDOM 留空则匹配全部在线节点"
          />
        </NFormItem>
        <NFormItem v-if="form.route_strategy === 'RANDOM'" label="选点策略">
          <NSelect v-model:value="form.pick_strategy" :options="pickStrategyOptions" />
        </NFormItem>
        <NFormItem label="并发防重入">
          <NSelect v-model:value="form.concurrency_policy" :options="concurrencyOptions" />
        </NFormItem>
        <NFormItem label="超时与重试">
          <NSpace align="center">
            <NInputNumber
              v-model:value="form.timeout_sec"
              :min="1"
              :max="86400"
              style="width: 150px"
            >
              <template #suffix>秒超时</template>
            </NInputNumber>
            <NInputNumber v-model:value="form.max_retries" :min="0" :max="10" style="width: 145px">
              <template #suffix>次重试</template>
            </NInputNumber>
            <NInputNumber
              v-model:value="form.retry_interval_sec"
              :min="1"
              :max="3600"
              style="width: 155px"
            >
              <template #suffix>秒间隔</template>
            </NInputNumber>
          </NSpace>
        </NFormItem>
        <NFormItem v-if="form.job_type === 'SHELL'" label="注入环境变量">
          <NInput
            v-model:value="form.envText"
            type="textarea"
            :rows="2"
            class="mono"
            placeholder="每行 KEY=VALUE"
          />
        </NFormItem>
        <NFormItem label="启用状态">
          <NSwitch v-model:value="form.enabled" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="modalOpen = false">取消</NButton>
          <NButton type="primary" :loading="saving" @click="handleSaveJob">保存并下发</NButton>
        </NSpace>
      </template>
    </NModal>

    <!-- Run Output Drawer -->
    <NDrawer v-model:show="runDrawerOpen" width="680">
      <NDrawerContent :title="`执行详情 · ${activeRun?.run_uuid || ''}`" closable>
        <template v-if="activeRun">
          <NSpace style="margin-bottom: 14px" wrap>
            <NTag :type="runStatusType(activeRun.status)" :bordered="false">{{
              activeRun.status
            }}</NTag>
            <NTag :bordered="false">Job #{{ activeRun.job_id }}</NTag>
            <NTag :bordered="false">Node {{ activeRun.node_id || '-' }}</NTag>
            <NTag :bordered="false">{{ activeRun.trigger_type }}</NTag>
            <NTag :bordered="false" class="tabular-nums"
              >Exit {{ activeRun.exit_code }} · {{ activeRun.duration_ms }}ms</NTag
            >
          </NSpace>

          <div v-if="activeRun.error_msg" class="error-banner">
            {{ activeRun.error_msg }}
          </div>

          <div class="output-label">标准输出 / 错误尾部（上限 64KB）</div>
          <pre class="output-console mono">{{ activeRun.output_tail || '（无输出内容）' }}</pre>
        </template>
      </NDrawerContent>
    </NDrawer>
  </div>
</template>

<style scoped>
.error-banner {
  padding: 10px 12px;
  margin-bottom: 12px;
  border-radius: 6px;
  background: rgba(244, 63, 94, 0.14);
  border: 1px solid rgba(244, 63, 94, 0.35);
  color: #fda4af;
  font-size: 13px;
}

.output-label {
  font-size: 12px;
  color: #94a3b8;
  margin-bottom: 6px;
}

.output-console {
  margin: 0;
  padding: 14px;
  border-radius: 8px;
  background: #090e1a;
  border: 1px solid #1f2937;
  color: #e2e8f0;
  font-size: 12.5px;
  line-height: 1.55;
  max-height: calc(100vh - 240px);
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-all;
}
</style>
