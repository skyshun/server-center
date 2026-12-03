<script setup lang="ts">
import { computed, h, onMounted, onUnmounted, reactive, ref, watch } from 'vue';
import {
  NAlert,
  NButton,
  NCard,
  NCheckbox,
  NCode,
  NDataTable,
  NDrawer,
  NDrawerContent,
  NEmpty,
  NForm,
  NFormItem,
  NGrid,
  NGridItem,
  NInput,
  NInputNumber,
  NModal,
  NPopconfirm,
  NRadioButton,
  NRadioGroup,
  NSelect,
  NSpace,
  NStatistic,
  NSwitch,
  NTabPane,
  NTabs,
  NTag,
  useMessage,
  type DataTableColumns,
} from 'naive-ui';
import {
  apiCreateQueueConnection,
  apiCreateQueuePipeline,
  apiDeleteQueueConnection,
  apiDeleteQueueDLQ,
  apiDeleteQueuePipeline,
  apiListQueueConnections,
  apiListQueueDecoders,
  apiListQueueStats,
  apiPeekQueueMessages,
  apiPingQueueConnection,
  apiPreviewQueueDecode,
  apiPurgeQueue,
  apiReplayQueueDLQ,
  apiTestQueueConnection,
  apiUpdateQueueConnection,
  apiUpdateQueuePipeline,
  type DecodedQueueMessage,
  type DecodedView,
  type EnrichedQueueStats,
  type QueueConnection,
  type QueueConnectionSavePayload,
  type QueuePipeline,
} from '@/api/client';
import { onRealtimeEvent } from '@/composables/useRealtimeStream';
import { useAuthStore } from '@/stores/auth';
import { useTasksStore } from '@/stores/tasks';

const message = useMessage();
const authStore = useAuthStore();
const tasksStore = useTasksStore();

const canOperate = computed(() => authStore.hasPermission('queue:operate'));

const loadingConns = ref(false);
const loadingStats = ref(false);
const connections = ref<QueueConnection[]>([]);
const selectedConnId = ref<number | null>(null);
const availableDecoders = ref<string[]>(['base64', 'gzip', 'zlib', 'php_serialize', 'json_pretty']);
const queueStats = ref<EnrichedQueueStats[]>([]);
const patternFilter = ref('');

const activeConn = computed(
  () => connections.value.find((c) => c.id === selectedConnId.value) ?? null
);

const decoderOptions = computed(() => availableDecoders.value.map((d) => ({ label: d, value: d })));

const layoutOptions = [
  { label: 'Plain List / ZSet', value: 'plain_list' },
  { label: 'Laravel Redis (queues / :delayed / :failed)', value: 'laravel_redis' },
  { label: 'BullMQ (:wait / :delayed / :active / :failed)', value: 'bullmq' },
  { label: 'Redis Stream', value: 'redis_stream' },
];

const totalReady = computed(() => queueStats.value.reduce((s, q) => s + q.ready_count, 0));
const totalDelayed = computed(() => queueStats.value.reduce((s, q) => s + q.delayed_count, 0));
const totalDLQ = computed(() => queueStats.value.reduce((s, q) => s + q.dead_letter_count, 0));

// --- Connection Modal (Regular / SSL-TLS / SSH Tunnel) ---
const connModalOpen = ref(false);
const connModalTab = ref<'basic' | 'tls' | 'ssh'>('basic');
const connEditingId = ref<number | null>(null);
const connSaving = ref(false);
const connTesting = ref(false);
const connTestFeedback = ref<{ ok: boolean; text: string } | null>(null);
const dsnImportText = ref('');
const connForm: any = reactive({
  name: '',
  driver: 'redis',
  host: '127.0.0.1',
  port: 6379,
  username: '',
  password: '',
  db_index: 0,
  tls_enabled: false,
  tls_insecure_skip_verify: false,
  key_prefix: '',
  default_decoders: ['json_pretty'] as string[],
  ssh_enabled: false,
  ssh_host: '',
  ssh_port: 22,
  ssh_username: 'root',
  ssh_auth_type: 'password' as 'password' | 'private_key',
  ssh_password: '',
  ssh_private_key: '',
  ssh_passphrase: '',
});

// --- Pipeline Modal ---
const pipeModalOpen = ref(false);
const pipeEditingId = ref<number | null>(null);
const pipeSaving = ref(false);
const pipeForm: any = reactive({
  queue_pattern: '',
  queue_layout: 'laravel_redis',
  dlq_name: '',
  delayed_zset_name: '',
  decoder_chain: ['json_pretty'] as string[],
});

// --- Message Inspector Drawer ---
const inspectOpen = ref(false);
const inspectLoading = ref(false);
const inspectQueue = ref<EnrichedQueueStats | null>(null);
const inspectKind = ref<'ready' | 'delayed' | 'dlq'>('ready');
const inspectDecoders = ref<string[]>([]);
const inspectResolvedKey = ref('');
const inspectItems = ref<DecodedQueueMessage[]>([]);
const selectedDLQIds = ref<string[]>([]);
const replayTargetQueue = ref('');
const replaying = ref(false);

// --- Double-Confirm Purge Modal ---
const purgeModalOpen = ref(false);
const purgeQueueName = ref('');
const purgeConfirmInput = ref('');
const purging = ref(false);

// --- Interactive Decoder Playground ---
const playgroundOpen = ref(false);
const playgroundPayload = ref('');
const playgroundChain = ref<string[]>(['base64', 'gzip', 'php_serialize', 'json_pretty']);
const playgroundResult = ref<DecodedView | null>(null);
const playgroundError = ref('');
const playgroundLoading = ref(false);

async function loadConnections() {
  loadingConns.value = true;
  try {
    const [conns, decs] = await Promise.all([apiListQueueConnections(), apiListQueueDecoders()]);
    connections.value = conns;
    if (decs.length > 0) availableDecoders.value = decs;
    if (selectedConnId.value === null && conns.length > 0) {
      selectedConnId.value = conns[0].id;
    } else if (selectedConnId.value !== null && !conns.some((c) => c.id === selectedConnId.value)) {
      selectedConnId.value = conns[0]?.id ?? null;
    }
  } catch (err: unknown) {
    message.error(extractErr(err, '加载队列连接失败'));
  } finally {
    loadingConns.value = false;
  }
}

async function loadStats() {
  if (!selectedConnId.value) {
    queueStats.value = [];
    return;
  }
  loadingStats.value = true;
  try {
    queueStats.value = await apiListQueueStats(selectedConnId.value, patternFilter.value.trim());
  } catch (err: unknown) {
    queueStats.value = [];
    message.error(extractErr(err, '拉取队列水位失败，请检查 Redis 连通性'));
  } finally {
    loadingStats.value = false;
  }
}

watch(selectedConnId, () => {
  void loadStats();
});

let unsubQueue: (() => void) | null = null;
onMounted(async () => {
  await loadConnections();
  await loadStats();
  unsubQueue = onRealtimeEvent('queue.updated', () => {
    void loadStats();
    if (inspectOpen.value && inspectQueue.value) {
      void fetchPeekMessages();
    }
  });
});

onUnmounted(() => {
  unsubQueue?.();
});

function openCreateConn() {
  connEditingId.value = null;
  connModalTab.value = 'basic';
  connTestFeedback.value = null;
  dsnImportText.value = '';
  connForm.name = '';
  connForm.driver = 'redis';
  connForm.host = '127.0.0.1';
  connForm.port = 6379;
  connForm.username = '';
  connForm.password = '';
  connForm.db_index = 0;
  connForm.tls_enabled = false;
  connForm.tls_insecure_skip_verify = false;
  connForm.key_prefix = '';
  connForm.default_decoders = ['json_pretty'];
  connForm.ssh_enabled = false;
  connForm.ssh_host = '';
  connForm.ssh_port = 22;
  connForm.ssh_username = 'root';
  connForm.ssh_auth_type = 'password';
  connForm.ssh_password = '';
  connForm.ssh_private_key = '';
  connForm.ssh_passphrase = '';
  connModalOpen.value = true;
}

function openEditConn(conn: QueueConnection) {
  connEditingId.value = conn.id;
  connModalTab.value = 'basic';
  connTestFeedback.value = null;
  dsnImportText.value = '';
  connForm.name = conn.name;
  connForm.driver = conn.driver;
  connForm.host = conn.options?.host || '127.0.0.1';
  connForm.port = conn.options?.port || 6379;
  connForm.username = conn.options?.username || '';
  connForm.password = conn.options?.password || '';
  connForm.db_index = conn.db_index;
  connForm.tls_enabled = conn.tls_enabled;
  connForm.tls_insecure_skip_verify = Boolean(conn.options?.tls_insecure_skip_verify);
  connForm.key_prefix = conn.key_prefix;
  connForm.default_decoders = [...(conn.default_decoders || ['json_pretty'])];
  const ssh = conn.options?.ssh;
  connForm.ssh_enabled = Boolean(ssh?.enabled);
  connForm.ssh_host = ssh?.host || '';
  connForm.ssh_port = ssh?.port || 22;
  connForm.ssh_username = ssh?.username || 'root';
  connForm.ssh_auth_type = ssh?.auth_type === 'private_key' ? 'private_key' : 'password';
  connForm.ssh_password = ssh?.password || '';
  connForm.ssh_private_key = ssh?.private_key || '';
  connForm.ssh_passphrase = ssh?.passphrase || '';
  connModalOpen.value = true;
}

function importFromDSN() {
  const raw = dsnImportText.value.trim();
  if (!raw) return;
  try {
    const normalized = raw.includes('://') ? raw : `redis://${raw}`;
    const u = new URL(normalized);
    if (u.hostname) connForm.host = u.hostname;
    if (u.port) connForm.port = Number(u.port) || 6379;
    connForm.username = decodeURIComponent(u.username || '');
    connForm.password = decodeURIComponent(u.password || '');
    const dbStr = u.pathname.replace(/^\/+/, '');
    if (dbStr && !Number.isNaN(Number(dbStr))) connForm.db_index = Number(dbStr);
    if (u.protocol === 'rediss:') connForm.tls_enabled = true;
    message.success('已从 DSN 解析并填充至常规配置');
  } catch {
    message.warning('DSN 格式无法解析，示例：redis://:password@172.16.0.50:10001/0');
  }
}

function handleSSHKeyFile(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const f = input.files?.[0];
  if (!f) return;
  const reader = new FileReader();
  reader.onload = () => {
    connForm.ssh_private_key = typeof reader.result === 'string' ? reader.result : '';
    message.success(`已载入私钥文件：${f.name}`);
  };
  reader.readAsText(f);
}

function buildConnPayload(): QueueConnectionSavePayload {
  return {
    id: connEditingId.value ?? undefined,
    name: connForm.name.trim(),
    driver: connForm.driver,
    db_index: connForm.db_index,
    tls_enabled: connForm.tls_enabled,
    key_prefix: connForm.key_prefix.trim(),
    default_decoders: connForm.default_decoders,
    options: {
      host: connForm.host.trim(),
      port: connForm.port || 6379,
      username: connForm.username.trim(),
      password: connForm.password,
      tls_insecure_skip_verify: connForm.tls_insecure_skip_verify,
      ssh: {
        enabled: connForm.ssh_enabled,
        host: connForm.ssh_host.trim(),
        port: connForm.ssh_port || 22,
        username: connForm.ssh_username.trim(),
        auth_type: connForm.ssh_auth_type,
        password: connForm.ssh_auth_type === 'password' ? connForm.ssh_password : '',
        private_key: connForm.ssh_auth_type === 'private_key' ? connForm.ssh_private_key : '',
        passphrase: connForm.ssh_auth_type === 'private_key' ? connForm.ssh_passphrase : '',
      },
    },
  };
}

async function handleTestConnInModal() {
  if (!connForm.host.trim()) {
    message.warning('请填写 Redis 主机地址');
    return;
  }
  if (connForm.ssh_enabled && (!connForm.ssh_host.trim() || !connForm.ssh_username.trim())) {
    connModalTab.value = 'ssh';
    message.warning('启用 SSH 隧道时必须填写 SSH 主机地址与用户名');
    return;
  }
  connTesting.value = true;
  connTestFeedback.value = null;
  try {
    const res = await apiTestQueueConnection(buildConnPayload());
    if (res.ok) {
      connTestFeedback.value = { ok: true, text: '连接测试通过 (PING → PONG)' };
      message.success('连接测试通过 (PONG)');
    } else {
      connTestFeedback.value = { ok: false, text: res.error || '连接失败' };
    }
  } catch (err: unknown) {
    connTestFeedback.value = { ok: false, text: extractErr(err, '连接测试失败') };
  } finally {
    connTesting.value = false;
  }
}

async function submitConn() {
  if (!connForm.name.trim()) {
    connModalTab.value = 'basic';
    message.warning('请输入连接名称');
    return;
  }
  if (!connForm.host.trim()) {
    connModalTab.value = 'basic';
    message.warning('请填写 Redis 主机地址');
    return;
  }
  if (connForm.ssh_enabled && (!connForm.ssh_host.trim() || !connForm.ssh_username.trim())) {
    connModalTab.value = 'ssh';
    message.warning('启用 SSH 隧道时必须填写 SSH 主机地址与用户名');
    return;
  }
  connSaving.value = true;
  try {
    const payload = buildConnPayload();
    if (connEditingId.value) {
      await apiUpdateQueueConnection(connEditingId.value, payload);
      message.success('队列连接已更新（Redis 与 SSH 凭据均已 AES-256-GCM 加密存储）');
    } else {
      const created = await apiCreateQueueConnection(payload);
      selectedConnId.value = created.id;
      message.success('队列连接创建成功');
    }
    connModalOpen.value = false;
    await loadConnections();
    await loadStats();
  } catch (err: unknown) {
    message.error(extractErr(err, '保存队列连接失败'));
  } finally {
    connSaving.value = false;
  }
}

async function handlePingConn(id: number) {
  try {
    const res = await apiPingQueueConnection(id);
    if (res.ok) {
      message.success('Redis 连通性探测正常 (PONG)');
    } else {
      message.error(res.error || '探测失败');
    }
    await loadConnections();
  } catch (err: unknown) {
    message.error(extractErr(err, '连通性探测失败'));
    await loadConnections();
  }
}

async function handleDeleteConn(id: number) {
  try {
    await apiDeleteQueueConnection(id);
    message.success('已删除队列连接');
    await loadConnections();
    await loadStats();
  } catch (err: unknown) {
    message.error(extractErr(err, '删除连接失败'));
  }
}

function openCreatePipe(defaultPattern = '') {
  pipeEditingId.value = null;
  pipeForm.queue_pattern = defaultPattern;
  pipeForm.queue_layout = 'laravel_redis';
  pipeForm.dlq_name = defaultPattern ? `${defaultPattern}:failed` : '';
  pipeForm.delayed_zset_name = defaultPattern ? `${defaultPattern}:delayed` : '';
  pipeForm.decoder_chain = ['json_pretty'];
  pipeModalOpen.value = true;
}

function openEditPipe(pipe: QueuePipeline) {
  pipeEditingId.value = pipe.id;
  pipeForm.queue_pattern = pipe.queue_pattern;
  pipeForm.queue_layout = pipe.queue_layout;
  pipeForm.dlq_name = pipe.dlq_name;
  pipeForm.delayed_zset_name = pipe.delayed_zset_name;
  pipeForm.decoder_chain = [...(pipe.decoder_chain || [])];
  pipeModalOpen.value = true;
}

async function submitPipe() {
  if (!selectedConnId.value || !pipeForm.queue_pattern.trim()) {
    message.warning('请填写队列匹配模式（支持 * 通配符）');
    return;
  }
  pipeSaving.value = true;
  try {
    if (pipeEditingId.value) {
      await apiUpdateQueuePipeline(pipeEditingId.value, {
        queue_pattern: pipeForm.queue_pattern.trim(),
        queue_layout: pipeForm.queue_layout,
        dlq_name: pipeForm.dlq_name.trim(),
        delayed_zset_name: pipeForm.delayed_zset_name.trim(),
        decoder_chain: pipeForm.decoder_chain,
      });
      message.success('解码管道配置已更新');
    } else {
      await apiCreateQueuePipeline(selectedConnId.value, {
        queue_pattern: pipeForm.queue_pattern.trim(),
        queue_layout: pipeForm.queue_layout,
        dlq_name: pipeForm.dlq_name.trim(),
        delayed_zset_name: pipeForm.delayed_zset_name.trim(),
        decoder_chain: pipeForm.decoder_chain,
      });
      message.success('解码管道创建成功');
    }
    pipeModalOpen.value = false;
    await loadConnections();
    await loadStats();
  } catch (err: unknown) {
    message.error(extractErr(err, '保存解码管道失败'));
  } finally {
    pipeSaving.value = false;
  }
}

async function handleDeletePipe(id: number) {
  try {
    await apiDeleteQueuePipeline(id);
    message.success('已删除解码管道');
    await loadConnections();
    await loadStats();
  } catch (err: unknown) {
    message.error(extractErr(err, '删除管道失败'));
  }
}

async function openInspector(row: EnrichedQueueStats, kind: 'ready' | 'delayed' | 'dlq') {
  inspectQueue.value = row;
  inspectKind.value = kind;
  inspectDecoders.value = [...(row.decoder_chain || ['json_pretty'])];
  replayTargetQueue.value = row.queue_name;
  selectedDLQIds.value = [];
  inspectOpen.value = true;
  await fetchPeekMessages();
}

async function fetchPeekMessages() {
  if (!selectedConnId.value || !inspectQueue.value) return;
  inspectLoading.value = true;
  try {
    let targetKey = inspectQueue.value.queue_name;
    if (inspectKind.value === 'dlq' && inspectQueue.value.dlq_name) {
      targetKey = inspectQueue.value.dlq_name;
    } else if (inspectKind.value === 'delayed' && inspectQueue.value.delayed_zset_name) {
      targetKey = inspectQueue.value.delayed_zset_name;
    }
    const resp = await apiPeekQueueMessages(selectedConnId.value, {
      queue: targetKey,
      kind: inspectKind.value,
      offset: 0,
      limit: 30,
      decoders: inspectDecoders.value,
    });
    inspectResolvedKey.value = resp.resolved_key;
    inspectItems.value = resp.items || [];
    selectedDLQIds.value = [];
  } catch (err: unknown) {
    inspectItems.value = [];
    message.error(extractErr(err, '无损预览消息失败'));
  } finally {
    inspectLoading.value = false;
  }
}

function toggleSelectDLQ(id: string, checked: boolean) {
  if (checked) {
    if (!selectedDLQIds.value.includes(id)) selectedDLQIds.value.push(id);
  } else {
    selectedDLQIds.value = selectedDLQIds.value.filter((x) => x !== id);
  }
}

function toggleSelectAllDLQ(checked: boolean) {
  selectedDLQIds.value = checked ? inspectItems.value.map((m) => m.id) : [];
}

async function handleReplayDLQ(msgIDs: string[]) {
  if (!selectedConnId.value || !inspectResolvedKey.value || !replayTargetQueue.value.trim()) {
    message.warning('请指定目标消费队列');
    return;
  }
  replaying.value = true;
  try {
    const res = await apiReplayQueueDLQ(selectedConnId.value, {
      dlq: inspectResolvedKey.value,
      target_queue: replayTargetQueue.value.trim(),
      msg_ids: msgIDs,
      batch_limit: msgIDs.length > 0 ? msgIDs.length : 100,
    });
    message.success(
      `Lua 原子重推完成：请求 ${res.requested}，成功 ${res.replayed}，跳过 ${res.skipped}`
    );
    await fetchPeekMessages();
    await loadStats();
  } catch (err: unknown) {
    message.error(extractErr(err, '死信重推失败'));
  } finally {
    replaying.value = false;
  }
}

async function handleDeleteDLQ(msgIDs: string[]) {
  if (!selectedConnId.value || !inspectResolvedKey.value || msgIDs.length === 0) return;
  try {
    const deleted = await apiDeleteQueueDLQ(selectedConnId.value, {
      dlq: inspectResolvedKey.value,
      msg_ids: msgIDs,
    });
    message.success(`已原子清理 ${deleted} 条死信消息`);
    await fetchPeekMessages();
    await loadStats();
  } catch (err: unknown) {
    message.error(extractErr(err, '删除死信失败'));
  }
}

function openPurgeModal(queueName: string) {
  purgeQueueName.value = queueName;
  purgeConfirmInput.value = '';
  purgeModalOpen.value = true;
}

async function submitPurge() {
  if (!selectedConnId.value || purgeConfirmInput.value.trim() !== purgeQueueName.value) {
    message.warning('请完整输入目标队列名称以确认高危清空操作');
    return;
  }
  purging.value = true;
  try {
    const task = await apiPurgeQueue(selectedConnId.value, {
      queue_name: purgeQueueName.value,
      confirm_queue_name: purgeConfirmInput.value.trim(),
    });
    tasksStore.upsertTask(task);
    tasksStore.drawerOpen = true;
    purgeModalOpen.value = false;
    message.success('已提交异步清空队列任务，可在任务抽屉查看实时进度');
  } catch (err: unknown) {
    message.error(extractErr(err, '清空队列提交失败'));
  } finally {
    purging.value = false;
  }
}

async function runPlaygroundDecode() {
  playgroundLoading.value = true;
  playgroundError.value = '';
  playgroundResult.value = null;
  try {
    playgroundResult.value = await apiPreviewQueueDecode({
      payload: playgroundPayload.value,
      decoder_chain: playgroundChain.value,
    });
  } catch (err: unknown) {
    playgroundError.value = extractErr(err, '解码失败');
  } finally {
    playgroundLoading.value = false;
  }
}

function formatEpoch(sec?: number) {
  if (!sec) return '-';
  const ms = sec > 1e12 ? sec : sec * 1000;
  return new Date(ms).toLocaleString();
}

function extractErr(err: unknown, fallback: string) {
  return (err as { response?: { data?: { error?: string } } })?.response?.data?.error || fallback;
}

const statsColumns: DataTableColumns<EnrichedQueueStats> = [
  {
    title: '队列名称',
    key: 'queue_name',
    minWidth: 210,
    render: (row) =>
      h('div', [
        h('div', { style: 'font-weight: 600; font-family: monospace;' }, row.queue_name),
        h(
          NSpace,
          { size: 4, style: 'margin-top: 4px;' },
          {
            default: () => [
              h(
                NTag,
                { size: 'tiny', bordered: false, type: 'info' },
                () => row.layout || 'plain_list'
              ),
              ...(row.decoder_chain || []).map((d) =>
                h(NTag, { size: 'tiny', bordered: false }, () => d)
              ),
            ],
          }
        ),
      ]),
  },
  {
    title: '待消费 (Ready)',
    key: 'ready_count',
    width: 120,
    render: (row) =>
      h(
        NTag,
        {
          type: row.ready_count > 1000 ? 'error' : row.ready_count > 0 ? 'warning' : 'success',
          bordered: false,
        },
        () => String(row.ready_count)
      ),
  },
  {
    title: '延迟 (Delayed)',
    key: 'delayed_count',
    width: 115,
    render: (row) => h('span', { class: 'tabular-nums' }, String(row.delayed_count)),
  },
  {
    title: '处理中 (Reserved)',
    key: 'reserved_count',
    width: 120,
    render: (row) => h('span', { class: 'tabular-nums' }, String(row.reserved_count)),
  },
  {
    title: '死信 (DLQ)',
    key: 'dead_letter_count',
    width: 110,
    render: (row) =>
      h(NTag, { type: row.dead_letter_count > 0 ? 'error' : 'default', bordered: false }, () =>
        String(row.dead_letter_count)
      ),
  },
  {
    title: '消费速率',
    key: 'consume_rate_sec',
    width: 110,
    render: (row) => h('span', { class: 'tabular-nums' }, `${row.consume_rate_sec.toFixed(1)} /s`),
  },
  {
    title: '运维操作',
    key: 'actions',
    width: 280,
    render: (row) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            type: 'info',
            onClick: () => openInspector(row, 'ready'),
          },
          () => '预览消息'
        ),
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            type: 'warning',
            onClick: () => openInspector(row, 'delayed'),
          },
          () => '延迟队列'
        ),
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            type: 'error',
            onClick: () => openInspector(row, 'dlq'),
          },
          () => `死信 (${row.dead_letter_count})`
        ),
        canOperate.value
          ? h(
              NButton,
              {
                size: 'tiny',
                quaternary: true,
                type: 'error',
                onClick: () => openPurgeModal(row.queue_name),
              },
              () => '清空'
            )
          : null,
      ]),
  },
];
</script>

<template>
  <div class="queues-page">
    <div class="page-head">
      <div>
        <h2>异构队列中心</h2>
        <p class="sub">
          中心化 Redis 连接池直连监控、多级可插拔 PayloadDecoder 无损预览与 Lua 原子死信重推
        </p>
      </div>
      <NSpace>
        <NButton secondary @click="playgroundOpen = true">解码器链调试台</NButton>
        <NButton v-if="canOperate" type="primary" @click="openCreateConn">新建队列连接</NButton>
      </NSpace>
    </div>

    <!-- Connections Selector & Summary -->
    <NCard size="small" style="margin-bottom: 16px">
      <div class="conn-toolbar">
        <NSpace align="center" wrap>
          <span style="color: #94a3b8; font-size: 13px">当前实例：</span>
          <NSelect
            v-model:value="selectedConnId"
            style="width: 280px"
            placeholder="请选择已配置的 Redis 连接"
            :loading="loadingConns"
            :options="
              connections.map((c) => ({
                label: `${c.name} (${c.driver.toUpperCase()} · ${c.status})`,
                value: c.id,
              }))
            "
          />
          <NTag
            v-if="activeConn"
            :type="activeConn.status === 'ACTIVE' ? 'success' : 'error'"
            :bordered="false"
          >
            {{ activeConn.status }}
          </NTag>
          <NTag v-if="activeConn?.options?.ssh?.enabled" type="info" size="small" :bordered="false">
            SSH 隧道: {{ activeConn.options.ssh.host }}:{{ activeConn.options.ssh.port || 22 }}
          </NTag>
          <NTag v-if="activeConn?.tls_enabled" type="warning" size="small" :bordered="false">
            TLS
          </NTag>
          <span v-if="activeConn?.masked_dsn" class="mono-dim">{{ activeConn.masked_dsn }}</span>
        </NSpace>

        <NSpace v-if="activeConn">
          <NButton size="small" secondary @click="handlePingConn(activeConn.id)"
            >连通性测试</NButton
          >
          <NButton v-if="canOperate" size="small" secondary @click="openEditConn(activeConn)"
            >编辑连接</NButton
          >
          <NPopconfirm v-if="canOperate" @positive-click="handleDeleteConn(activeConn.id)">
            <template #trigger>
              <NButton size="small" quaternary type="error">删除</NButton>
            </template>
            确认删除队列连接 {{ activeConn.name }} 及关联解码管道？
          </NPopconfirm>
        </NSpace>
      </div>
      <NAlert v-if="activeConn?.last_error" type="error" style="margin-top: 10px" :bordered="false">
        最近一次连接异常：{{ activeConn.last_error }}
      </NAlert>
    </NCard>

    <NGrid v-if="activeConn" :cols="4" :x-gap="12" style="margin-bottom: 16px">
      <NGridItem>
        <NCard size="small"><NStatistic label="已发现队列" :value="queueStats.length" /></NCard>
      </NGridItem>
      <NGridItem>
        <NCard size="small"><NStatistic label="待消费积压 (Ready)" :value="totalReady" /></NCard>
      </NGridItem>
      <NGridItem>
        <NCard size="small"><NStatistic label="延迟队列 (Delayed)" :value="totalDelayed" /></NCard>
      </NGridItem>
      <NGridItem>
        <NCard size="small"><NStatistic label="死信总数 (DLQ)" :value="totalDLQ" /></NCard>
      </NGridItem>
    </NGrid>

    <NTabs v-if="activeConn" type="line" animated>
      <NTabPane name="stats" tab="实时水位监控">
        <NSpace style="margin-bottom: 12px" justify="space-between">
          <NSpace>
            <NInput
              v-model:value="patternFilter"
              placeholder="按 Key 模式过滤（如 laravel:queues:*）"
              style="width: 300px"
              clearable
              @keyup.enter="loadStats"
            />
            <NButton type="primary" secondary :loading="loadingStats" @click="loadStats"
              >刷新水位</NButton
            >
          </NSpace>
        </NSpace>
        <NDataTable
          :columns="statsColumns"
          :data="queueStats"
          :loading="loadingStats"
          :bordered="false"
          size="small"
          :row-key="(r: EnrichedQueueStats) => r.queue_name"
        />
      </NTabPane>

      <NTabPane name="pipelines" :tab="`解码管道配置 (${activeConn.pipelines?.length ?? 0})`">
        <NSpace style="margin-bottom: 12px" justify="space-between">
          <span style="color: #94a3b8; font-size: 13px">
            按队列匹配模式配置键布局与 PayloadDecoder 串联算子（如 base64 → gzip → php_serialize →
            json_pretty）
          </span>
          <NButton v-if="canOperate" size="small" type="primary" @click="openCreatePipe()"
            >新增解码管道</NButton
          >
        </NSpace>
        <NEmpty
          v-if="!activeConn.pipelines?.length"
          description="暂未配置自定义解码管道，默认使用连接默认解码链"
        />
        <NGrid v-else :cols="2" :x-gap="12" :y-gap="12">
          <NGridItem v-for="p in activeConn.pipelines" :key="p.id">
            <NCard size="small" :title="p.queue_pattern">
              <template #header-extra>
                <NSpace :size="6">
                  <NTag size="small" type="info" :bordered="false">{{ p.queue_layout }}</NTag>
                  <NButton v-if="canOperate" size="tiny" secondary @click="openEditPipe(p)"
                    >编辑</NButton
                  >
                  <NPopconfirm v-if="canOperate" @positive-click="handleDeletePipe(p.id)">
                    <template #trigger>
                      <NButton size="tiny" quaternary type="error">删除</NButton>
                    </template>
                    确认删除解码管道 {{ p.queue_pattern }}？
                  </NPopconfirm>
                </NSpace>
              </template>
              <div class="pipe-meta">
                <div>
                  <strong>死信队列键：</strong><code>{{ p.dlq_name || '自动推断' }}</code>
                </div>
                <div>
                  <strong>延迟 ZSet 键：</strong
                  ><code>{{ p.delayed_zset_name || '自动推断' }}</code>
                </div>
                <div style="margin-top: 6px">
                  <strong>解码链：</strong>
                  <NSpace inline :size="4">
                    <NTag
                      v-for="(step, idx) in p.decoder_chain"
                      :key="idx"
                      size="small"
                      type="success"
                      :bordered="false"
                    >
                      {{ idx + 1 }}. {{ step }}
                    </NTag>
                  </NSpace>
                </div>
              </div>
            </NCard>
          </NGridItem>
        </NGrid>
      </NTabPane>
    </NTabs>

    <NCard v-else>
      <NEmpty description="尚未配置任何消息队列连接，请点击右上角【新建队列连接】接入 Redis">
        <template #extra>
          <NButton v-if="canOperate" type="primary" @click="openCreateConn"
            >立即配置 Redis 连接</NButton
          >
        </template>
      </NEmpty>
    </NCard>

    <!-- Message Inspector & DLQ Replay Drawer -->
    <NDrawer v-model:show="inspectOpen" :width="780" placement="right">
      <NDrawerContent :title="`消息无损预览 · ${inspectQueue?.queue_name ?? ''}`" closable>
        <NSpace vertical :size="12">
          <NSpace align="center" justify="space-between" wrap>
            <NSpace align="center">
              <NButton
                size="small"
                :type="inspectKind === 'ready' ? 'primary' : 'default'"
                @click="
                  inspectKind = 'ready';
                  fetchPeekMessages();
                "
                >待消费 (Ready)</NButton
              >
              <NButton
                size="small"
                :type="inspectKind === 'delayed' ? 'warning' : 'default'"
                @click="
                  inspectKind = 'delayed';
                  fetchPeekMessages();
                "
                >延迟队列 (Delayed)</NButton
              >
              <NButton
                size="small"
                :type="inspectKind === 'dlq' ? 'error' : 'default'"
                @click="
                  inspectKind = 'dlq';
                  fetchPeekMessages();
                "
                >死信队列 (DLQ)</NButton
              >
            </NSpace>
            <span class="mono-dim">Key: {{ inspectResolvedKey }}</span>
          </NSpace>

          <NSpace align="center" wrap>
            <span style="font-size: 12px; color: #94a3b8">临时覆盖解码链：</span>
            <NSelect
              v-model:value="inspectDecoders"
              multiple
              :options="decoderOptions"
              style="min-width: 340px"
              placeholder="按顺序选择解码器"
            />
            <NButton
              size="small"
              type="primary"
              secondary
              :loading="inspectLoading"
              @click="fetchPeekMessages"
            >
              重新解码预览
            </NButton>
          </NSpace>

          <!-- DLQ Batch Replay & Delete Bar -->
          <NCard v-if="inspectKind === 'dlq' && canOperate" size="small" class="dlq-bar">
            <NSpace align="center" justify="space-between" wrap>
              <NSpace align="center">
                <NCheckbox
                  :checked="
                    inspectItems.length > 0 && selectedDLQIds.length === inspectItems.length
                  "
                  :indeterminate="
                    selectedDLQIds.length > 0 && selectedDLQIds.length < inspectItems.length
                  "
                  @update:checked="toggleSelectAllDLQ"
                  >全选 ({{ selectedDLQIds.length }}/{{ inspectItems.length }})</NCheckbox
                >
                <NInput
                  v-model:value="replayTargetQueue"
                  size="small"
                  style="width: 220px"
                  placeholder="目标消费队列名"
                />
              </NSpace>
              <NSpace>
                <NButton
                  size="small"
                  type="primary"
                  :disabled="selectedDLQIds.length === 0"
                  :loading="replaying"
                  @click="handleReplayDLQ(selectedDLQIds)"
                >
                  Lua 原子重推选中 ({{ selectedDLQIds.length }})
                </NButton>
                <NPopconfirm @positive-click="handleReplayDLQ([])">
                  <template #trigger>
                    <NButton size="small" secondary type="warning" :loading="replaying"
                      >批量重推前 100 条</NButton
                    >
                  </template>
                  确认通过 Redis Lua 脚本原子重推最多 100 条死信回 {{ replayTargetQueue }}？
                </NPopconfirm>
                <NPopconfirm
                  v-if="selectedDLQIds.length > 0"
                  @positive-click="handleDeleteDLQ(selectedDLQIds)"
                >
                  <template #trigger>
                    <NButton size="small" quaternary type="error">删除选中</NButton>
                  </template>
                  确认永久删除选中的 {{ selectedDLQIds.length }} 条死信消息？
                </NPopconfirm>
              </NSpace>
            </NSpace>
          </NCard>

          <NEmpty
            v-if="!inspectLoading && inspectItems.length === 0"
            description="当前队列暂无消息"
          />

          <div v-for="msg in inspectItems" :key="msg.id" class="msg-card">
            <div class="msg-head">
              <NSpace align="center" :size="8">
                <NCheckbox
                  v-if="inspectKind === 'dlq' && canOperate"
                  :checked="selectedDLQIds.includes(msg.id)"
                  @update:checked="(v: boolean) => toggleSelectDLQ(msg.id, v)"
                />
                <code class="msg-id">{{ msg.id }}</code>
                <NTag size="tiny" :bordered="false">{{ msg.raw_size }} B</NTag>
                <NTag v-if="msg.decoded?.content_type" size="tiny" type="info" :bordered="false">
                  {{ msg.decoded.content_type }}
                </NTag>
                <NTag
                  v-if="msg.decoded"
                  size="tiny"
                  :type="msg.decoded.lossless ? 'success' : 'warning'"
                  :bordered="false"
                >
                  {{ msg.decoded.lossless ? '可逆编码' : '只读安全解析' }}
                </NTag>
                <NTag v-if="msg.score_or_eta" size="tiny" type="warning" :bordered="false">
                  ETA: {{ formatEpoch(msg.score_or_eta) }}
                </NTag>
              </NSpace>
              <NSpace v-if="inspectKind === 'dlq' && canOperate" :size="4">
                <NButton size="tiny" type="primary" secondary @click="handleReplayDLQ([msg.id])"
                  >重推</NButton
                >
                <NButton size="tiny" quaternary type="error" @click="handleDeleteDLQ([msg.id])"
                  >删除</NButton
                >
              </NSpace>
            </div>

            <div v-if="msg.decoded?.metadata" class="msg-meta">
              <NTag v-for="(val, k) in msg.decoded.metadata" :key="k" size="tiny" :bordered="false">
                {{ k }}={{ val }}
              </NTag>
            </div>

            <NAlert v-if="msg.decode_error" type="warning" :bordered="false" style="margin: 6px 0">
              解码失败（已降级展示原始内容）：{{ msg.decode_error }}
            </NAlert>

            <pre class="payload-pre">{{ msg.decoded?.formatted ?? '' }}</pre>
          </div>
        </NSpace>
      </NDrawerContent>
    </NDrawer>

    <!-- Create/Edit Connection Modal (Multi-Tab: Regular / SSL-TLS / SSH Tunnel) -->
    <NModal
      v-model:show="connModalOpen"
      preset="card"
      :title="connEditingId ? '编辑队列连接' : '新建 Redis 队列连接'"
      style="width: 600px"
    >
      <NTabs v-model:value="connModalTab" type="line" animated>
        <NTabPane name="basic" tab="常规配置">
          <NForm label-placement="left" label-width="100" style="margin-top: 8px">
            <NFormItem label="连接名称" required>
              <NInput v-model:value="connForm.name" placeholder="如 线上订单 Redis (.50)" />
            </NFormItem>
            <NFormItem label="中间件驱动">
              <NSelect
                v-model:value="connForm.driver"
                :options="[{ label: 'Redis (List / Stream / ZSet)', value: 'redis' }]"
              />
            </NFormItem>
            <NFormItem label="连接地址" required>
              <div style="display: flex; gap: 8px; width: 100%; align-items: center">
                <NInput
                  v-model:value="connForm.host"
                  placeholder="内网或直连主机，如 172.16.0.50"
                  style="flex: 1"
                />
                <span style="color: #64748b">:</span>
                <NInputNumber
                  v-model:value="connForm.port"
                  :min="1"
                  :max="65535"
                  style="width: 130px"
                />
              </div>
            </NFormItem>
            <NFormItem label="密码">
              <NInput
                v-model:value="connForm.password"
                type="password"
                show-password-on="click"
                placeholder="Redis 密码（支持任意特殊字符；编辑时保持 ****** 则不修改）"
              />
            </NFormItem>
            <NFormItem label="用户名">
              <NInput
                v-model:value="connForm.username"
                placeholder="（可选）Redis 6+ ACL 用户名，普通密码认证留空"
              />
            </NFormItem>
            <NFormItem label="DB 索引">
              <NInputNumber v-model:value="connForm.db_index" :min="0" :max="15" />
            </NFormItem>
            <NFormItem label="Key 前缀">
              <NInput
                v-model:value="connForm.key_prefix"
                placeholder="可选，如 laravel_database_"
              />
            </NFormItem>
            <NFormItem label="默认解码链">
              <NSelect
                v-model:value="connForm.default_decoders"
                multiple
                :options="decoderOptions"
              />
            </NFormItem>
            <NFormItem label="DSN 快捷导入">
              <div style="display: flex; gap: 8px; width: 100%">
                <NInput
                  v-model:value="dsnImportText"
                  size="small"
                  placeholder="可选：粘贴 redis://:pass@host:port/0 自动拆分填充"
                />
                <NButton size="small" secondary @click="importFromDSN">解析填充</NButton>
              </div>
            </NFormItem>
          </NForm>
        </NTabPane>

        <NTabPane name="tls" tab="SSL/TLS">
          <NForm label-placement="left" label-width="130" style="margin-top: 12px">
            <NFormItem label="启用 SSL/TLS">
              <NSwitch v-model:value="connForm.tls_enabled" />
            </NFormItem>
            <NFormItem v-if="connForm.tls_enabled" label="跳过证书校验">
              <NSwitch v-model:value="connForm.tls_insecure_skip_verify" />
              <span style="margin-left: 10px; font-size: 12px; color: #94a3b8"
                >适用于内网自签名证书</span
              >
            </NFormItem>
          </NForm>
        </NTabPane>

        <NTabPane name="ssh" :tab="connForm.ssh_enabled ? 'SSH 隧道 (已启用)' : 'SSH 隧道'">
          <NAlert type="info" :bordered="false" style="margin: 8px 0 12px">
            开启后将先通过 SSH 跳板机建立加密隧道，再由跳板机访问「常规配置」中填写的内网 Redis
            地址（如 <code>172.xx.x.50:10001</code>）。
          </NAlert>
          <NForm label-placement="left" label-width="100">
            <NFormItem label="启用SSH隧道">
              <NSwitch v-model:value="connForm.ssh_enabled" />
            </NFormItem>
            <template v-if="connForm.ssh_enabled">
              <NFormItem label="SSH 地址" required>
                <div style="display: flex; gap: 8px; width: 100%; align-items: center">
                  <NInput
                    v-model:value="connForm.ssh_host"
                    placeholder="跳板机公网 IP 或域名，如 59.63.165.50"
                    style="flex: 1"
                  />
                  <span style="color: #64748b">:</span>
                  <NInputNumber
                    v-model:value="connForm.ssh_port"
                    :min="1"
                    :max="65535"
                    style="width: 120px"
                  />
                </div>
              </NFormItem>
              <NFormItem label="SSH 用户名" required>
                <NInput v-model:value="connForm.ssh_username" placeholder="如 root / ubuntu" />
              </NFormItem>
              <NFormItem label="认证方式">
                <NRadioGroup v-model:value="connForm.ssh_auth_type">
                  <NRadioButton value="password">密码认证</NRadioButton>
                  <NRadioButton value="private_key">私钥认证 (PEM)</NRadioButton>
                </NRadioGroup>
              </NFormItem>
              <NFormItem v-if="connForm.ssh_auth_type === 'password'" label="SSH 密码" required>
                <NInput
                  v-model:value="connForm.ssh_password"
                  type="password"
                  show-password-on="click"
                  placeholder="SSH 登录密码（AES-256-GCM 加密存储）"
                />
              </NFormItem>
              <template v-else>
                <NFormItem label="导入私钥文件">
                  <input type="file" accept=".pem,.key,.ppk,*" @change="handleSSHKeyFile" />
                </NFormItem>
                <NFormItem label="私钥内容" required>
                  <NInput
                    v-model:value="connForm.ssh_private_key"
                    type="textarea"
                    :rows="4"
                    placeholder="粘贴 -----BEGIN OPENSSH PRIVATE KEY----- 或 RSA PEM 私钥（编辑时保持 ****** 不修改）"
                  />
                </NFormItem>
                <NFormItem label="私钥口令">
                  <NInput
                    v-model:value="connForm.ssh_passphrase"
                    type="password"
                    show-password-on="click"
                    placeholder="（可选）私钥加密口令 Passphrase"
                  />
                </NFormItem>
              </template>
            </template>
          </NForm>
        </NTabPane>
      </NTabs>

      <NAlert
        v-if="connTestFeedback"
        :type="connTestFeedback.ok ? 'success' : 'error'"
        :bordered="false"
        style="margin-top: 12px"
      >
        {{ connTestFeedback.text }}
      </NAlert>

      <template #footer>
        <div style="display: flex; justify-content: space-between; align-items: center">
          <NButton secondary type="info" :loading="connTesting" @click="handleTestConnInModal">
            测试连接
          </NButton>
          <NSpace>
            <NButton @click="connModalOpen = false">取消</NButton>
            <NButton type="primary" :loading="connSaving" @click="submitConn">保存连接</NButton>
          </NSpace>
        </div>
      </template>
    </NModal>

    <!-- Create/Edit Pipeline Modal -->
    <NModal
      v-model:show="pipeModalOpen"
      preset="card"
      :title="pipeEditingId ? '编辑解码管道' : '新增队列解码管道'"
      style="width: 540px"
    >
      <NForm label-placement="left" label-width="110">
        <NFormItem label="队列匹配模式" required>
          <NInput v-model:value="pipeForm.queue_pattern" placeholder="如 laravel:queues:order*" />
        </NFormItem>
        <NFormItem label="队列键布局">
          <NSelect v-model:value="pipeForm.queue_layout" :options="layoutOptions" />
        </NFormItem>
        <NFormItem label="死信队列键">
          <NInput
            v-model:value="pipeForm.dlq_name"
            placeholder="可选，如 laravel:queues:orders:failed"
          />
        </NFormItem>
        <NFormItem label="延迟 ZSet 键">
          <NInput
            v-model:value="pipeForm.delayed_zset_name"
            placeholder="可选，如 laravel:queues:orders:delayed"
          />
        </NFormItem>
        <NFormItem label="解码器串联链">
          <NSelect v-model:value="pipeForm.decoder_chain" multiple :options="decoderOptions" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="pipeModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="pipeSaving" @click="submitPipe">保存管道</NButton>
        </NSpace>
      </template>
    </NModal>

    <!-- Double-Confirmation Async Purge Modal -->
    <NModal
      v-model:show="purgeModalOpen"
      preset="card"
      title="高危操作二次确认 · 异步清空队列"
      style="width: 480px"
    >
      <NAlert type="error" :bordered="false" style="margin-bottom: 14px">
        清空队列将永久删除
        <strong>{{ purgeQueueName }}</strong>
        中的所有未消费消息，操作将以异步任务执行并记入不可篡改安全审计日志！
      </NAlert>
      <NFormItem label="请输入完整队列名以确认">
        <NInput v-model:value="purgeConfirmInput" :placeholder="purgeQueueName" />
      </NFormItem>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="purgeModalOpen = false">取消</NButton>
          <NButton
            type="error"
            :disabled="purgeConfirmInput.trim() !== purgeQueueName"
            :loading="purging"
            @click="submitPurge"
          >
            确认异步清空
          </NButton>
        </NSpace>
      </template>
    </NModal>

    <!-- Interactive Decoder Playground Modal -->
    <NModal
      v-model:show="playgroundOpen"
      preset="card"
      title="PayloadDecoder 链式解码调试台"
      style="width: 680px"
    >
      <NSpace vertical :size="12">
        <NSelect
          v-model:value="playgroundChain"
          multiple
          :options="decoderOptions"
          placeholder="选择解码器串联顺序"
        />
        <NInput
          v-model:value="playgroundPayload"
          type="textarea"
          :rows="4"
          placeholder="粘贴原始消息体（支持 Base64 / Gzip / PHP serialize() / Laravel JSON 信封）"
        />
        <NButton type="primary" :loading="playgroundLoading" @click="runPlaygroundDecode"
          >执行链式解码</NButton
        >
        <NAlert v-if="playgroundError" type="error" :bordered="false">{{ playgroundError }}</NAlert>
        <div v-if="playgroundResult">
          <NSpace :size="6" style="margin-bottom: 8px">
            <NTag type="info" size="small" :bordered="false">{{
              playgroundResult.content_type
            }}</NTag>
            <NTag
              v-for="step in playgroundResult.decoder_chain"
              :key="step"
              size="small"
              :bordered="false"
              >{{ step }}</NTag
            >
          </NSpace>
          <NCode :code="playgroundResult.formatted" language="json" word-wrap />
        </div>
      </NSpace>
    </NModal>
  </div>
</template>

<style scoped>
.queues-page {
  display: flex;
  flex-direction: column;
}
.page-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 16px;
}
.page-head h2 {
  margin: 0;
  font-size: 20px;
}
.sub {
  margin: 4px 0 0;
  font-size: 13px;
  color: #94a3b8;
}
.conn-toolbar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
}
.mono-dim {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 12px;
  color: #94a3b8;
}
.pipe-meta {
  font-size: 13px;
  line-height: 1.7;
  color: #cbd5e1;
}
.dlq-bar {
  background: rgba(239, 68, 68, 0.08);
  border: 1px solid rgba(239, 68, 68, 0.25);
}
.msg-card {
  background: #0f172a;
  border: 1px solid #1e293b;
  border-radius: 8px;
  padding: 10px 12px;
}
.msg-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 6px;
}
.msg-id {
  font-size: 12px;
  color: #38bdf8;
}
.msg-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  margin-bottom: 6px;
}
.payload-pre {
  margin: 0;
  padding: 10px;
  background: #020617;
  border-radius: 6px;
  font-size: 12px;
  line-height: 1.5;
  color: #e2e8f0;
  max-height: 280px;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-all;
}
</style>
