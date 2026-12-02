<script setup lang="ts">
import { computed, h, onMounted, reactive, ref } from 'vue';
import { useRouter } from 'vue-router';
import {
  NAlert,
  NButton,
  NCard,
  NCode,
  NDataTable,
  NForm,
  NFormItem,
  NInput,
  NInputNumber,
  NModal,
  NPopconfirm,
  NSelect,
  NSpace,
  NTag,
  useMessage,
  type DataTableColumns,
} from 'naive-ui';
import {
  apiCreateBootstrapToken,
  apiDeleteNode,
  apiListBootstrapTokens,
  apiRevokeBootstrapToken,
  apiUpdateNode,
  type BootstrapTokenItem,
  type NodeItem,
} from '@/api/client';
import { useNodesStore } from '@/stores/nodes';

const router = useRouter();
const message = useMessage();
const nodesStore = useNodesStore();

const statusFilter = ref<string | null>(null);
const keyword = ref('');

// Edit node modal
const editModalOpen = ref(false);
const editForm = reactive({ id: '', name: '', labelsText: '' });
const savingNode = ref(false);

// Onboarding wizard modal
const wizardOpen = ref(false);
const tokens = ref<BootstrapTokenItem[]>([]);
const centerGrpcAddr = ref('127.0.0.1:9090');
const createdPlainToken = ref('');
const tokenForm = reactive({
  name: 'prod-onboarding',
  labelsText: 'env=prod,role=worker',
  maxUses: 0,
  ttlHours: 72,
});
const creatingToken = ref(false);

const filteredNodes = computed(() => {
  return nodesStore.nodes.filter((n) => {
    if (statusFilter.value && n.status !== statusFilter.value) return false;
    if (keyword.value.trim()) {
      const kw = keyword.value.trim().toLowerCase();
      const hay =
        `${n.name} ${n.hostname} ${n.primary_ip} ${JSON.stringify(n.labels)}`.toLowerCase();
      if (!hay.includes(kw)) return false;
    }
    return true;
  });
});

function formatMB(bytes?: number) {
  if (!bytes) return '-';
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

function formatAgo(ms?: number) {
  if (!ms) return '-';
  const sec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (sec < 60) return `${sec}s 前`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m 前`;
  return `${Math.floor(sec / 3600)}h 前`;
}

function parseLabels(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const part of text.split(/[,;\n]/)) {
    const trimmed = part.trim();
    if (!trimmed) continue;
    const idx = trimmed.indexOf('=');
    if (idx > 0) {
      out[trimmed.slice(0, idx).trim()] = trimmed.slice(idx + 1).trim();
    }
  }
  return out;
}

function openEditModal(node: NodeItem) {
  editForm.id = node.id;
  editForm.name = node.name;
  editForm.labelsText = Object.entries(node.labels || {})
    .map(([k, v]) => `${k}=${v}`)
    .join(', ');
  editModalOpen.value = true;
}

async function handleSaveNode() {
  savingNode.value = true;
  try {
    await apiUpdateNode(editForm.id, {
      name: editForm.name.trim(),
      labels: parseLabels(editForm.labelsText),
    });
    message.success('节点属性已更新');
    editModalOpen.value = false;
    await nodesStore.refreshNodes();
  } catch (err: unknown) {
    message.error((err as Error)?.message || '更新失败');
  } finally {
    savingNode.value = false;
  }
}

async function handleDeleteNode(id: string) {
  try {
    await apiDeleteNode(id);
    message.success('节点已移除');
    await nodesStore.refreshNodes();
  } catch (err: unknown) {
    message.error((err as Error)?.message || '删除失败');
  }
}

async function openWizard() {
  wizardOpen.value = true;
  createdPlainToken.value = '';
  try {
    const res = await apiListBootstrapTokens();
    tokens.value = res.items;
    centerGrpcAddr.value = res.grpc_addr.startsWith(':')
      ? `${window.location.hostname}${res.grpc_addr}`
      : res.grpc_addr;
  } catch {
    message.error('加载引导令牌列表失败');
  }
}

async function handleCreateToken() {
  creatingToken.value = true;
  try {
    const res = await apiCreateBootstrapToken({
      name: tokenForm.name.trim() || 'onboarding-token',
      default_labels: parseLabels(tokenForm.labelsText),
      max_uses: tokenForm.maxUses,
      ttl_hours: tokenForm.ttlHours,
    });
    createdPlainToken.value = res.plain_token;
    tokens.value.unshift(res.token);
    message.success('已生成新接入引导令牌（明文仅展示一次）');
  } catch (err: unknown) {
    message.error((err as Error)?.message || '创建令牌失败');
  } finally {
    creatingToken.value = false;
  }
}

async function handleRevokeToken(id: number) {
  await apiRevokeBootstrapToken(id);
  const t = tokens.value.find((x) => x.id === id);
  if (t) t.revoked = true;
  message.success('令牌已吊销');
}

const agentQuickStartSnippet = computed(() => {
  const tok = createdPlainToken.value || 'bt_dev_default_token';
  return `# 1. 准备 agent.yaml（Windows 本地演示自动启用 MockDriver；Linux 默认连接 /var/run/supervisor.sock）
SC_AGENT_GRPC_ADDR="${centerGrpcAddr.value}" \\
SC_AGENT_BOOTSTRAP_TOKEN="${tok}" \\
./server-agent`;
});

const columns: DataTableColumns<NodeItem> = [
  {
    title: '节点名称 / 主机名',
    key: 'name',
    render: (row) =>
      h('div', [
        h('div', { style: 'font-weight:600' }, row.name || row.hostname),
        h('div', { class: 'mono', style: 'font-size:11px;color:#64748b' }, row.id),
      ]),
  },
  {
    title: '状态',
    key: 'status',
    width: 96,
    render: (row) =>
      h(
        NTag,
        { type: row.status === 'ONLINE' ? 'success' : 'error', size: 'small' },
        { default: () => row.status }
      ),
  },
  {
    title: '主 IP / 系统',
    key: 'ip',
    render: (row) =>
      h('div', { class: 'mono', style: 'font-size:12px' }, [
        h('div', row.primary_ip),
        h(
          'div',
          { style: 'color:#64748b;font-size:11px' },
          `${row.os_info.os}/${row.os_info.arch} · ${row.os_info.cpu_cores}C`
        ),
      ]),
  },
  {
    title: '标签 / 驱动',
    key: 'labels',
    render: (row) => {
      const tags = [
        ...Object.entries(row.labels || {}).map(([k, v]) =>
          h(NTag, { size: 'tiny', bordered: false, type: 'info' }, { default: () => `${k}=${v}` })
        ),
        ...(row.drivers || []).map((d) =>
          h(NTag, { size: 'tiny', bordered: false }, { default: () => d })
        ),
      ];
      return h(NSpace, { size: 4 }, { default: () => tags });
    },
  },
  {
    title: 'CPU / MEM / RSS',
    key: 'metrics',
    render: (row) =>
      h(
        'div',
        { class: 'mono tabular-nums', style: 'font-size:12px' },
        `${(row.metrics?.cpu_usage_pct ?? 0).toFixed(1)}% / ${(row.metrics?.mem_usage_pct ?? 0).toFixed(1)}% / ${formatMB(row.metrics?.agent_rss_bytes)}`
      ),
  },
  {
    title: '最后心跳',
    key: 'last_heartbeat_at',
    width: 100,
    render: (row) =>
      h(
        'span',
        { class: 'tabular-nums', style: 'color:#94a3b8;font-size:12px' },
        formatAgo(row.last_heartbeat_at)
      ),
  },
  {
    title: '操作',
    key: 'actions',
    width: 210,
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
                secondary: true,
                onClick: () => router.push({ path: '/processes', query: { node_id: row.id } }),
              },
              { default: () => '进程' }
            ),
            h(
              NButton,
              { size: 'tiny', secondary: true, onClick: () => openEditModal(row) },
              { default: () => '编辑' }
            ),
            h(
              NPopconfirm,
              { onPositiveClick: () => handleDeleteNode(row.id) },
              {
                trigger: () =>
                  h(
                    NButton,
                    { size: 'tiny', type: 'error', quaternary: true },
                    { default: () => '删除' }
                  ),
                default: () => '确认删除该节点及其进程缓存？',
              }
            ),
          ],
        }
      ),
  },
];

onMounted(() => {
  void nodesStore.refreshNodes();
});
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">节点资产与接入向导</h2>
        <p class="page-subtitle">
          实时纳管 Linux 生产节点与 Windows 本地调试 Agent，支持标签分组与引导令牌签发
        </p>
      </div>
      <NSpace>
        <NButton size="small" secondary @click="nodesStore.refreshNodes()">刷新</NButton>
        <NButton size="small" type="primary" @click="openWizard">接入新节点 / 令牌管理</NButton>
      </NSpace>
    </div>

    <NCard size="small">
      <NSpace style="margin-bottom: 14px" align="center">
        <NInput
          v-model:value="keyword"
          placeholder="搜索节点名、IP 或标签..."
          clearable
          style="width: 260px"
        />
        <NSelect
          v-model:value="statusFilter"
          clearable
          placeholder="状态筛选"
          style="width: 140px"
          :options="[
            { label: 'ONLINE', value: 'ONLINE' },
            { label: 'OFFLINE', value: 'OFFLINE' },
          ]"
        />
      </NSpace>

      <NDataTable
        :columns="columns"
        :data="filteredNodes"
        :row-key="(r: NodeItem) => r.id"
        size="small"
      />
    </NCard>

    <NModal
      v-model:show="editModalOpen"
      preset="card"
      title="编辑节点名称与标签"
      style="width: 460px"
    >
      <NForm>
        <NFormItem label="显示名称">
          <NInput v-model:value="editForm.name" />
        </NFormItem>
        <NFormItem label="节点标签（逗号分隔 key=value）">
          <NInput v-model:value="editForm.labelsText" placeholder="env=prod, role=order-worker" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="editModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="savingNode" @click="handleSaveNode">保存</NButton>
        </NSpace>
      </template>
    </NModal>

    <NModal
      v-model:show="wizardOpen"
      preset="card"
      title="节点接入向导与 Bootstrap Token 管理"
      style="width: 35%"
    >
      <NSpace vertical :size="14">
        <NCard size="small" title="生成新的接入引导令牌" embedded>
          <NForm
            inline
            label-placement="top"
            style="
              display: grid;
              grid-template-columns: 1fr 1fr 90px 90px auto;
              gap: 10px;
              align-items: end;
            "
          >
            <NFormItem label="令牌名称">
              <NInput v-model:value="tokenForm.name" />
            </NFormItem>
            <NFormItem label="默认标签">
              <NInput v-model:value="tokenForm.labelsText" />
            </NFormItem>
            <NFormItem label="次数(0无限)" style="width: 80px">
              <NInputNumber v-model:value="tokenForm.maxUses" :min="0" />
            </NFormItem>
            <NFormItem label="有效期(h)" style="width: 80px">
              <NInputNumber v-model:value="tokenForm.ttlHours" :min="0" />
            </NFormItem>
            <NFormItem>
              <NButton type="primary" :loading="creatingToken" @click="handleCreateToken"
                >生成</NButton
              >
            </NFormItem>
          </NForm>
        </NCard>

        <NAlert
          v-if="createdPlainToken"
          type="success"
          title="新令牌已生成（请立即复制，关闭后不再显示明文）"
        >
          <code class="mono">{{ createdPlainToken }}</code>
        </NAlert>

        <NCard size="small" title="Agent 快速启动命令" embedded>
          <NCode :code="agentQuickStartSnippet" language="bash" word-wrap />
        </NCard>

        <NCard size="small" title="已签发引导令牌列表" embedded>
          <div v-for="t in tokens" :key="t.id" class="token-row">
            <div>
              <span style="font-weight: 600">{{ t.name }}</span>
              <span class="mono" style="margin-left: 8px; color: #94a3b8">{{
                t.token_preview
              }}</span>
              <span class="tabular-nums" style="margin-left: 8px; font-size: 12px; color: #64748b">
                已用 {{ t.used_count }} / {{ t.max_uses === 0 ? '∞' : t.max_uses }}
              </span>
            </div>
            <NSpace align="center">
              <NTag size="tiny" :type="t.revoked ? 'error' : 'success'">{{
                t.revoked ? '已吊销' : '有效'
              }}</NTag>
              <NButton
                v-if="!t.revoked"
                size="tiny"
                type="error"
                quaternary
                @click="handleRevokeToken(t.id)"
                >吊销</NButton
              >
            </NSpace>
          </div>
        </NCard>
      </NSpace>
    </NModal>
  </div>
</template>

<style scoped>
.token-row {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 6px 0;
  border-bottom: 1px solid #1f2937;
}
.token-row:last-child {
  border-bottom: none;
}
</style>
