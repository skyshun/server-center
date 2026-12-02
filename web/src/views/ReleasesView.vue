<script setup lang="ts">
import { computed, h, onMounted, reactive, ref } from 'vue';
import {
  NAlert,
  NButton,
  NCard,
  NDataTable,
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
  NTag,
  useMessage,
  type DataTableColumns,
} from 'naive-ui';
import {
  apiDeleteRelease,
  apiListReleases,
  apiRolloutRelease,
  apiUploadRelease,
  type AgentReleaseItem,
} from '@/api/client';
import { useAuthStore } from '@/stores/auth';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';

const message = useMessage();
const authStore = useAuthStore();
const nodesStore = useNodesStore();
const tasksStore = useTasksStore();

const canUpgrade = computed(() => authStore.hasPermission('upgrade:write'));

const loading = ref(false);
const releases = ref<AgentReleaseItem[]>([]);
const osFilter = ref<string | null>(null);
const archFilter = ref<string | null>(null);

// --- Upload Release Modal ---
const uploadModalOpen = ref(false);
const uploading = ref(false);
const selectedFile = ref<File | null>(null);
const uploadForm = reactive({
  version: '',
  os: 'linux',
  arch: 'amd64',
  release_notes: '',
  gray_selector_text: '{}',
});

// --- Canary Rollout Modal ---
const rolloutModalOpen = ref(false);
const rolloutRelease = ref<AgentReleaseItem | null>(null);
const rolloutMode = ref<'nodes' | 'labels'>('labels');
const rolloutNodeIds = ref<string[]>([]);
const rolloutLabelText = ref('{"env":"staging"}');
const rolloutCanaryCount = ref<number>(1);
const rollingOut = ref(false);

const onlineMatchingNodes = computed(() => {
  const rel = rolloutRelease.value;
  if (!rel) return [];
  return nodesStore.nodes.filter(
    (n) =>
      n.status === 'ONLINE' &&
      n.os_info?.os?.toLowerCase() === rel.os.toLowerCase() &&
      n.os_info?.arch?.toLowerCase() === rel.arch.toLowerCase()
  );
});

const linuxCount = computed(() => releases.value.filter((r) => r.os === 'linux').length);
const windowsCount = computed(() => releases.value.filter((r) => r.os === 'windows').length);

async function loadReleases() {
  loading.value = true;
  try {
    releases.value = await apiListReleases({
      os: osFilter.value || undefined,
      arch: archFilter.value || undefined,
    });
  } catch (err: unknown) {
    message.error(extractErr(err, '加载版本仓库失败'));
  } finally {
    loading.value = false;
  }
}

onMounted(async () => {
  await Promise.all([loadReleases(), nodesStore.refreshAll()]);
});

function openUploadModal() {
  selectedFile.value = null;
  uploadForm.version = '';
  uploadForm.os = 'linux';
  uploadForm.arch = 'amd64';
  uploadForm.release_notes = '';
  uploadForm.gray_selector_text = '{}';
  uploadModalOpen.value = true;
}

function onFileChange(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const f = input.files?.[0] ?? null;
  selectedFile.value = f;
  if (f) {
    const lower = f.name.toLowerCase();
    if (lower.includes('windows') || lower.endsWith('.exe')) uploadForm.os = 'windows';
    else if (lower.includes('linux')) uploadForm.os = 'linux';
    if (lower.includes('arm64') || lower.includes('aarch64')) uploadForm.arch = 'arm64';
    else if (lower.includes('amd64') || lower.includes('x86_64')) uploadForm.arch = 'amd64';
  }
}

async function submitUpload() {
  if (!selectedFile.value) {
    message.warning('请选择编译好的 Agent 二进制文件');
    return;
  }
  if (!uploadForm.version.trim()) {
    message.warning('请填写版本号（如 v1.2.0）');
    return;
  }
  try {
    JSON.parse(uploadForm.gray_selector_text || '{}');
  } catch {
    message.warning('默认灰度标签选择器必须是合法 JSON');
    return;
  }

  uploading.value = true;
  try {
    const fd = new FormData();
    fd.append('file', selectedFile.value);
    fd.append('version', uploadForm.version.trim());
    fd.append('os', uploadForm.os);
    fd.append('arch', uploadForm.arch);
    fd.append('release_notes', uploadForm.release_notes.trim());
    fd.append('gray_selector', uploadForm.gray_selector_text.trim() || '{}');
    const rel = await apiUploadRelease(fd);
    message.success(`上传成功 · SHA256: ${rel.sha256_hex.slice(0, 16)}...`);
    uploadModalOpen.value = false;
    await loadReleases();
  } catch (err: unknown) {
    message.error(extractErr(err, '上传版本包失败'));
  } finally {
    uploading.value = false;
  }
}

function openRolloutModal(rel: AgentReleaseItem) {
  rolloutRelease.value = rel;
  rolloutNodeIds.value = [];
  const hasGray = rel.gray_selector && Object.keys(rel.gray_selector).length > 0;
  rolloutLabelText.value = hasGray ? JSON.stringify(rel.gray_selector) : '{}';
  rolloutMode.value = hasGray ? 'labels' : 'nodes';
  rolloutCanaryCount.value = 1;
  rolloutModalOpen.value = true;
}

async function submitRollout() {
  if (!rolloutRelease.value) return;
  const payload: {
    node_ids?: string[];
    label_selector?: Record<string, string>;
    canary_count?: number;
  } = {};

  if (rolloutMode.value === 'nodes') {
    if (rolloutNodeIds.value.length === 0) {
      message.warning('请至少选择一个匹配的在线节点');
      return;
    }
    payload.node_ids = rolloutNodeIds.value;
  } else {
    try {
      payload.label_selector = JSON.parse(rolloutLabelText.value || '{}') as Record<string, string>;
    } catch {
      message.warning('标签选择器不是合法的 JSON 对象');
      return;
    }
    if (rolloutCanaryCount.value > 0) {
      payload.canary_count = rolloutCanaryCount.value;
    }
  }

  rollingOut.value = true;
  try {
    const res = await apiRolloutRelease(rolloutRelease.value.id, payload);
    tasksStore.upsertTask(res.task);
    tasksStore.drawerOpen = true;
    rolloutModalOpen.value = false;
    message.success(`已向 ${res.matched_nodes.length} 台节点下发灰度自升级指令`);
  } catch (err: unknown) {
    message.error(extractErr(err, '下发灰度升级失败'));
  } finally {
    rollingOut.value = false;
  }
}

async function handleDelete(rel: AgentReleaseItem) {
  try {
    await apiDeleteRelease(rel.id);
    message.success(`已删除版本 ${rel.version} (${rel.os}/${rel.arch})`);
    await loadReleases();
  } catch (err: unknown) {
    message.error(extractErr(err, '删除版本失败'));
  }
}

function copySHA(sha: string) {
  void navigator.clipboard?.writeText(sha);
  message.success('已复制完整 SHA-256 校验值');
}

function formatSize(bytes: number) {
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function extractErr(err: unknown, fallback: string) {
  return (err as { response?: { data?: { error?: string } } })?.response?.data?.error || fallback;
}

const columns: DataTableColumns<AgentReleaseItem> = [
  {
    title: '版本与目标架构',
    key: 'version',
    width: 220,
    render: (row) =>
      h(NSpace, { align: 'center', size: 6 }, () => [
        h('strong', { style: 'font-family: monospace; font-size: 14px;' }, row.version),
        h(
          NTag,
          { size: 'small', type: row.os === 'linux' ? 'success' : 'info', bordered: false },
          () => `${row.os}/${row.arch}`
        ),
      ]),
  },
  {
    title: '文件体积',
    key: 'size_bytes',
    width: 110,
    render: (row) => h('span', { class: 'tabular-nums' }, formatSize(row.size_bytes)),
  },
  {
    title: 'SHA-256 防篡改校验值',
    key: 'sha256_hex',
    minWidth: 220,
    render: (row) =>
      h(NSpace, { align: 'center', size: 6 }, () => [
        h(
          'code',
          { style: 'font-size: 12px; color: #38bdf8;' },
          `${row.sha256_hex.slice(0, 20)}...`
        ),
        h(
          NButton,
          { size: 'tiny', quaternary: true, onClick: () => copySHA(row.sha256_hex) },
          () => '复制'
        ),
      ]),
  },
  {
    title: '默认灰度标签',
    key: 'gray_selector',
    width: 180,
    render: (row) => {
      const entries = Object.entries(row.gray_selector || {});
      if (entries.length === 0) return h('span', { style: 'color: #64748b;' }, '无限制');
      return h(NSpace, { size: 4 }, () =>
        entries.map(([k, v]) => h(NTag, { size: 'tiny', bordered: false }, () => `${k}=${v}`))
      );
    },
  },
  {
    title: '发布说明',
    key: 'release_notes',
    ellipsis: { tooltip: true },
    render: (row) => row.release_notes || '-',
  },
  {
    title: '上传时间',
    key: 'created_at',
    width: 165,
    render: (row) => new Date(row.created_at).toLocaleString(),
  },
  {
    title: '操作',
    key: 'actions',
    width: 160,
    render: (row) =>
      canUpgrade.value
        ? h(NSpace, { size: 6 }, () => [
            h(
              NButton,
              {
                size: 'tiny',
                type: 'primary',
                secondary: true,
                onClick: () => openRolloutModal(row),
              },
              () => '灰度下发'
            ),
            h(
              NPopconfirm,
              { onPositiveClick: () => handleDelete(row) },
              {
                trigger: () =>
                  h(NButton, { size: 'tiny', quaternary: true, type: 'error' }, () => '删除'),
                default: () => `确认删除版本 ${row.version} (${row.os}/${row.arch})？`,
              }
            ),
          ])
        : h('span', { style: 'color: #64748b; font-size: 12px;' }, '只读'),
  },
];
</script>

<template>
  <div class="releases-page">
    <div class="page-head">
      <div>
        <h2>Agent 灰度版本发布</h2>
        <p class="sub">
          多架构静态二进制托管、自动 SHA-256 计算、限时签名分发与按节点/标签灰度无感自升级
        </p>
      </div>
      <NButton v-if="canUpgrade" type="primary" @click="openUploadModal"
        >上传 Agent 二进制包</NButton
      >
    </div>

    <NGrid :cols="3" :x-gap="12" style="margin-bottom: 16px">
      <NGridItem>
        <NCard size="small"><NStatistic label="托管版本总数" :value="releases.length" /></NCard>
      </NGridItem>
      <NGridItem>
        <NCard size="small"><NStatistic label="Linux 生产包" :value="linuxCount" /></NCard>
      </NGridItem>
      <NGridItem>
        <NCard size="small"><NStatistic label="Windows 调试包" :value="windowsCount" /></NCard>
      </NGridItem>
    </NGrid>

    <NCard size="small">
      <NSpace style="margin-bottom: 12px" align="center">
        <NSelect
          v-model:value="osFilter"
          clearable
          placeholder="筛选 OS"
          style="width: 140px"
          :options="[
            { label: 'Linux', value: 'linux' },
            { label: 'Windows', value: 'windows' },
          ]"
          @update:value="loadReleases"
        />
        <NSelect
          v-model:value="archFilter"
          clearable
          placeholder="筛选架构"
          style="width: 140px"
          :options="[
            { label: 'amd64', value: 'amd64' },
            { label: 'arm64', value: 'arm64' },
          ]"
          @update:value="loadReleases"
        />
        <NButton size="small" secondary :loading="loading" @click="loadReleases">刷新列表</NButton>
      </NSpace>

      <NDataTable
        :columns="columns"
        :data="releases"
        :loading="loading"
        :bordered="false"
        size="small"
        :row-key="(r: AgentReleaseItem) => r.id"
      />
    </NCard>

    <!-- Upload Release Modal -->
    <NModal
      v-model:show="uploadModalOpen"
      preset="card"
      title="上传多架构 Agent 二进制包（≤ 64MB）"
      style="width: 540px"
    >
      <NForm label-placement="left" label-width="110">
        <NFormItem label="二进制文件" required>
          <input type="file" @change="onFileChange" />
        </NFormItem>
        <NFormItem label="版本号" required>
          <NInput v-model:value="uploadForm.version" placeholder="如 v1.2.0" />
        </NFormItem>
        <NFormItem label="目标系统">
          <NSelect
            v-model:value="uploadForm.os"
            :options="[
              { label: 'Linux', value: 'linux' },
              { label: 'Windows', value: 'windows' },
            ]"
          />
        </NFormItem>
        <NFormItem label="目标架构">
          <NSelect
            v-model:value="uploadForm.arch"
            :options="[
              { label: 'amd64 (x86_64)', value: 'amd64' },
              { label: 'arm64 (aarch64)', value: 'arm64' },
            ]"
          />
        </NFormItem>
        <NFormItem label="默认灰度标签">
          <NInput
            v-model:value="uploadForm.gray_selector_text"
            placeholder='如 {"env":"staging"}'
          />
        </NFormItem>
        <NFormItem label="发布说明">
          <NInput
            v-model:value="uploadForm.release_notes"
            type="textarea"
            :rows="3"
            placeholder="版本变更摘要"
          />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="uploadModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="uploading" @click="submitUpload"
            >上传并计算 SHA-256</NButton
          >
        </NSpace>
      </template>
    </NModal>

    <!-- Canary Rollout Modal -->
    <NModal
      v-model:show="rolloutModalOpen"
      preset="card"
      :title="`灰度下发 Agent 自升级 · ${rolloutRelease?.version ?? ''} (${rolloutRelease?.os}/${rolloutRelease?.arch})`"
      style="width: 580px"
    >
      <NAlert type="info" :bordered="false" style="margin-bottom: 14px">
        Agent 收到指令后将流式下载并校验 SHA-256，通过
        <code>--version</code> 自检后原子替换旧二进制并主动退出，由宿主机
        <code>systemd</code>（<code>Restart=always</code>）在 2 秒内无缝拉起。
      </NAlert>

      <NForm label-placement="left" label-width="110">
        <NFormItem label="圈选模式">
          <NRadioGroup v-model:value="rolloutMode">
            <NRadioButton value="nodes">按指定节点</NRadioButton>
            <NRadioButton value="labels">按标签选择器灰度</NRadioButton>
          </NRadioGroup>
        </NFormItem>

        <NFormItem v-if="rolloutMode === 'nodes'" label="目标在线节点">
          <NSelect
            v-model:value="rolloutNodeIds"
            multiple
            placeholder="仅列出在线且 OS/Arch 匹配的节点"
            :options="
              onlineMatchingNodes.map((n) => ({
                label: `${n.name || n.hostname} (${n.id} · ${n.agent_version})`,
                value: n.id,
              }))
            "
          />
        </NFormItem>

        <template v-else>
          <NFormItem label="标签选择器">
            <NInput
              v-model:value="rolloutLabelText"
              placeholder='如 {"env":"staging"}，空对象 {} 匹配全部'
            />
          </NFormItem>
          <NFormItem label="灰度批次上限">
            <NInputNumber v-model:value="rolloutCanaryCount" :min="0" :max="500" />
            <span style="margin-left: 8px; font-size: 12px; color: #94a3b8"
              >0 表示不限台数全量升级</span
            >
          </NFormItem>
        </template>
      </NForm>

      <div class="match-hint">
        当前平台在线且架构匹配（{{ rolloutRelease?.os }}/{{ rolloutRelease?.arch }}）节点共
        <strong>{{ onlineMatchingNodes.length }}</strong> 台。
      </div>

      <template #footer>
        <NSpace justify="end">
          <NButton @click="rolloutModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="rollingOut" @click="submitRollout"
            >确认下发 SELF_UPGRADE</NButton
          >
        </NSpace>
      </template>
    </NModal>
  </div>
</template>

<style scoped>
.releases-page {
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
.match-hint {
  font-size: 12px;
  color: #94a3b8;
  padding: 6px 10px;
  background: #0f172a;
  border-radius: 6px;
}
</style>
