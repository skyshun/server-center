<script setup lang="ts">
import { computed, h, onMounted, reactive, ref } from 'vue';
import { useRoute } from 'vue-router';
import {
  NAlert,
  NButton,
  NCard,
  NDataTable,
  NDrawer,
  NDrawerContent,
  NForm,
  NFormItem,
  NInput,
  NModal,
  NPopconfirm,
  NSelect,
  NSpace,
  NSwitch,
  NTabPane,
  NTabs,
  NTag,
  NTooltip,
  useMessage,
  type DataTableColumns,
} from 'naive-ui';
import {
  apiDeleteProcessConfig,
  apiDeployProcessConfig,
  apiListProcessConfigs,
  apiProcessAction,
  apiRedeployProcessConfig,
  type NodeProcess,
  type ProcessConfigItem,
} from '@/api/client';
import { useAuthStore } from '@/stores/auth';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';
import LogTerminal from '@/components/LogTerminal.vue';

const route = useRoute();
const message = useMessage();
const authStore = useAuthStore();
const nodesStore = useNodesStore();
const tasksStore = useTasksStore();

const canOperate = computed(() => authStore.hasPermission('process:operate'));
const canConfig = computed(() => authStore.hasPermission('process:config'));

const activeTab = ref<'processes' | 'configs'>('processes');

const selectedNodeId = ref<string | null>(
  typeof route.query.node_id === 'string' ? route.query.node_id : null
);
const driverFilter = ref<string | null>(null);
const stateFilter = ref<string | null>(null);
const keyword = ref('');
const hideSystemUnits = ref(true);

const PROTECTED_OS_UNITS = new Set([
  'sshd.service',
  'ssh.service',
  'dbus.service',
  'dbus-broker.service',
  'network.service',
  'networkmanager.service',
  'networking.service',
  'firewalld.service',
  'iptables.service',
  'ip6tables.service',
  'nftables.service',
  'ufw.service',
  'polkit.service',
  'auditd.service',
  'rsyslog.service',
  'syslog.service',
  'crond.service',
  'cron.service',
  'lvm2-lvmetad.service',
  'multipathd.service',
  'rpcbind.service',
]);

const HIDDEN_OS_NOISE_UNITS = new Set([
  'chronyd.service',
  'ntpd.service',
  'irqbalance.service',
  'tuned.service',
  'sysstat.service',
  'atd.service',
  'avahi-daemon.service',
  'postfix.service',
  'acpid.service',
  'abrt-ccpp.service',
  'abrtd.service',
  'kdump.service',
  'rhel-readonly.service',
  'rhel-dmesg.service',
  'rhel-domainname.service',
  'rhel-import-state.service',
  'rhel-loadmodules.service',
  'microcode.service',
  'vmtoolsd.service',
  'qemu-guest-agent.service',
  'cloud-init.service',
  'cloud-final.service',
  'cloud-config.service',
  'cloud-init-local.service',
  'snapd.service',
  'unattended-upgrades.service',
  'udisks2.service',
  'accounts-daemon.service',
  'multipathd.service',
  'thermald.service',
]);

type ProtectionLevel = 'none' | 'platform-core' | 'os-critical';

function isProtectedOSUnit(p: NodeProcess): boolean {
  if (p.driver !== 'systemd') return false;
  const u = (p.name || '').trim().toLowerCase();
  if (PROTECTED_OS_UNITS.has(u)) return true;
  return (
    u.startsWith('systemd-') ||
    u.startsWith('getty@') ||
    u.startsWith('serial-getty@') ||
    u.startsWith('user@')
  );
}

function isPlatformCoreUnit(p: NodeProcess): boolean {
  if (p.driver !== 'systemd') return false;
  const u = (p.name || '').trim().toLowerCase();
  return u === 'server-center.service' || u === 'server-agent.service';
}

function isHiddenOSUnit(p: NodeProcess): boolean {
  if (p.driver !== 'systemd') return false;
  const u = (p.name || '').trim().toLowerCase();
  if (isProtectedOSUnit(p) || HIDDEN_OS_NOISE_UNITS.has(u)) return true;
  return (
    u.startsWith('lvm2-') ||
    u.startsWith('kmod-') ||
    u.startsWith('dracut-') ||
    u.startsWith('plymouth-') ||
    u.startsWith('rhel-') ||
    u.startsWith('ebtables') ||
    u.startsWith('blk-availability')
  );
}

function getProtectionLevel(p: NodeProcess): ProtectionLevel {
  if (isProtectedOSUnit(p)) return 'os-critical';
  if (isPlatformCoreUnit(p)) return 'platform-core';
  return 'none';
}

// Managed remote configs state
const loadingConfigs = ref(false);
const processConfigs = ref<ProcessConfigItem[]>([]);
const configDriverFilter = ref<string | null>(null);

// Log drawer state
const logDrawerOpen = ref(false);
const activeLogTarget = ref<{
  nodeId: string;
  driver: string;
  program: string;
  title: string;
} | null>(null);

const SUPERVISOR_TEMPLATE = `[program:my-worker]
command=/usr/bin/env php artisan queue:work --sleep=3 --tries=3
directory=/var/www/app
user=www-data
numprocs=1
autostart=true
autorestart=true
stdout_logfile=/var/log/supervisor/my-worker.out.log
stderr_logfile=/var/log/supervisor/my-worker.err.log
`;

const SYSTEMD_TEMPLATE = `[Unit]
Description=Managed Application Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/my-app
ExecStart=/opt/my-app/server
Restart=always
RestartSec=3s
StandardOutput=append:/var/log/my-app.out.log
StandardError=append:/var/log/my-app.err.log

[Install]
WantedBy=multi-user.target
`;

// Create / Edit & Deploy config modal state
const configModalOpen = ref(false);
const configEditing = ref(false);
const deployingConfig = ref(false);
const configForm = reactive({
  name: '',
  nodeIds: [] as string[],
  driver: 'supervisor',
  fileName: '',
  content: '',
});

// Delete config modal state (local + optional remote remove & reload)
const deleteModalOpen = ref(false);
const deletingConfig = ref(false);
const deleteTarget = ref<ProcessConfigItem | null>(null);
const deleteApplyRemote = ref(true);
const deleteNodeIds = ref<string[]>([]);

const nodeOptions = computed(() =>
  nodesStore.nodes.map((n) => ({
    label: `${n.name || n.hostname} (${n.status})`,
    value: n.id,
  }))
);

const hiddenSystemUnitCount = computed(() => {
  return nodesStore.processes.filter((p) => {
    if (selectedNodeId.value && p.node_id !== selectedNodeId.value) return false;
    if (driverFilter.value && p.driver !== driverFilter.value) return false;
    return isHiddenOSUnit(p);
  }).length;
});

const filteredProcesses = computed(() => {
  return nodesStore.processes.filter((p) => {
    if (selectedNodeId.value && p.node_id !== selectedNodeId.value) return false;
    if (driverFilter.value && p.driver !== driverFilter.value) return false;
    if (stateFilter.value && p.state !== stateFilter.value) return false;
    if (hideSystemUnits.value && isHiddenOSUnit(p)) return false;
    if (keyword.value.trim()) {
      const kw = keyword.value.trim().toLowerCase();
      const hay = `${p.name} ${p.group_name} ${p.driver} ${p.description}`.toLowerCase();
      if (!hay.includes(kw)) return false;
    }
    return true;
  });
});

const filteredConfigs = computed(() => {
  return processConfigs.value.filter((cfg) => {
    if (configDriverFilter.value && cfg.driver !== configDriverFilter.value) return false;
    return true;
  });
});

function parseTargetNodeIds(selectorJson: string): string[] {
  if (!selectorJson) return [];
  try {
    const parsed = JSON.parse(selectorJson) as { node_ids?: string[] };
    return Array.isArray(parsed.node_ids) ? parsed.node_ids.filter(Boolean) : [];
  } catch {
    return [];
  }
}

function fullProgramName(p: NodeProcess): string {
  // systemd units are always addressed by their real unit name (e.g. "server-center.service"),
  // never with Supervisor's "group:name" prefix.
  if (p.driver === 'systemd') return p.name;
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

async function loadConfigs() {
  loadingConfigs.value = true;
  try {
    processConfigs.value = await apiListProcessConfigs();
  } catch (err: unknown) {
    message.error(extractErr(err, '加载远程托管配置列表失败'));
  } finally {
    loadingConfigs.value = false;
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
    message.error(extractErr(err, '指令派发失败'));
  }
}

async function handleReloadSelectedNode(driverOverride?: string) {
  const targets = selectedNodeId.value
    ? [selectedNodeId.value]
    : nodesStore.onlineNodes.map((n) => n.id);
  if (targets.length === 0) {
    message.warning('当前无在线节点可执行重载');
    return;
  }
  try {
    const firstProc = filteredProcesses.value[0];
    const drv = driverOverride || firstProc?.driver || '';
    const task = await apiProcessAction({
      node_ids: targets,
      driver: drv,
      action: 'reload',
    });
    tasksStore.trackTask(task, true);
    message.info(
      `已对 ${targets.length} 台节点下发配置重载 (${drv === 'systemd' ? 'systemctl daemon-reload' : 'reread + update'})`
    );
  } catch (err: unknown) {
    message.error(extractErr(err, '重载下发失败'));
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

function applyDriverTemplate(driver: string) {
  configForm.driver = driver;
  if (driver === 'systemd') {
    if (
      !configForm.fileName ||
      configForm.fileName.endsWith('.conf') ||
      configForm.fileName.endsWith('.ini')
    ) {
      configForm.fileName = 'my-app.service';
    }
    if (!configForm.content.trim() || configForm.content.includes('[program:')) {
      configForm.content = SYSTEMD_TEMPLATE;
    }
  } else {
    if (!configForm.fileName || configForm.fileName.endsWith('.service')) {
      configForm.fileName = 'my-worker.conf';
    }
    if (!configForm.content.trim() || configForm.content.includes('[Unit]')) {
      configForm.content = SUPERVISOR_TEMPLATE;
    }
  }
}

function openCreateConfigModal() {
  configEditing.value = false;
  configForm.name = '';
  configForm.nodeIds = selectedNodeId.value
    ? [selectedNodeId.value]
    : nodesStore.onlineNodes.length > 0
      ? [nodesStore.onlineNodes[0].id]
      : [];
  const sampleNode = nodesStore.nodes.find((n) => n.id === configForm.nodeIds[0]);
  const defaultDrv =
    sampleNode?.drivers?.find((d) => d === 'supervisor' || d === 'systemd') ||
    sampleNode?.drivers?.[0] ||
    'supervisor';
  configForm.driver = defaultDrv;
  configForm.fileName = defaultDrv === 'systemd' ? 'my-app.service' : 'my-worker.conf';
  configForm.content = defaultDrv === 'systemd' ? SYSTEMD_TEMPLATE : SUPERVISOR_TEMPLATE;
  configModalOpen.value = true;
}

function openEditConfigModal(cfg: ProcessConfigItem) {
  configEditing.value = true;
  configForm.name = cfg.name;
  configForm.driver = cfg.driver;
  configForm.fileName = cfg.file_name;
  configForm.content = cfg.content;
  const savedNodes = parseTargetNodeIds(cfg.target_selector_json);
  configForm.nodeIds =
    savedNodes.length > 0
      ? savedNodes
      : nodesStore.onlineNodes.length > 0
        ? [nodesStore.onlineNodes[0].id]
        : [];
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
      name: configForm.name.trim() || configForm.fileName.trim(),
      driver: configForm.driver,
      file_name: configForm.fileName.trim(),
      content: configForm.content,
    });
    configModalOpen.value = false;
    tasksStore.trackTask(res.task, true);
    const reloadHint =
      configForm.driver === 'systemd'
        ? 'systemctl daemon-reload + try-restart'
        : 'supervisorctl reread + update';
    message.success(
      `配置 ${res.config.file_name} (v${res.config.version}) 已下发并触发 ${reloadHint}`
    );
    await loadConfigs();
  } catch (err: unknown) {
    message.error(extractErr(err, '配置下发失败'));
  } finally {
    deployingConfig.value = false;
  }
}

async function handleRedeployConfig(cfg: ProcessConfigItem) {
  const targetNodes = parseTargetNodeIds(cfg.target_selector_json);
  if (targetNodes.length === 0) {
    message.warning('该配置未关联目标节点，请点击「编辑并下发」指定目标节点');
    openEditConfigModal(cfg);
    return;
  }
  try {
    const res = await apiRedeployProcessConfig(cfg.id, targetNodes);
    tasksStore.trackTask(res.task, true);
    message.success(
      `已重新下发 ${cfg.file_name} (v${cfg.version}) 到 ${targetNodes.length} 台节点并触发重载`
    );
  } catch (err: unknown) {
    message.error(extractErr(err, '重新下发失败'));
  }
}

function openDeleteConfigModal(cfg: ProcessConfigItem) {
  deleteTarget.value = cfg;
  deleteNodeIds.value = parseTargetNodeIds(cfg.target_selector_json);
  deleteApplyRemote.value = deleteNodeIds.value.length > 0;
  deleteModalOpen.value = true;
}

async function confirmDeleteConfig() {
  if (!deleteTarget.value) return;
  deletingConfig.value = true;
  try {
    const cfg = deleteTarget.value;
    const res = await apiDeleteProcessConfig(cfg.id, {
      apply_remote: deleteApplyRemote.value,
      node_ids: deleteNodeIds.value,
    });
    deleteModalOpen.value = false;
    if (res.task) {
      tasksStore.trackTask(res.task, true);
      message.success(`已删除配置 ${cfg.file_name}，并下发远程清理与立即重载任务`);
    } else {
      message.success(`已从控制台删除托管配置记录 ${cfg.file_name}`);
    }
    await loadConfigs();
  } catch (err: unknown) {
    message.error(extractErr(err, '删除托管配置失败'));
  } finally {
    deletingConfig.value = false;
  }
}

function extractErr(err: unknown, fallback: string): string {
  return (
    (err as { response?: { data?: { error?: string } } })?.response?.data?.error ||
    (err as Error)?.message ||
    fallback
  );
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
    title: '进程 / 服务名',
    key: 'name',
    width: 245,
    render: (row) => {
      const level = getProtectionLevel(row);
      return h('div', [
        h('div', { class: 'mono', style: 'font-weight:500' }, fullProgramName(row)),
        h(
          NSpace,
          { size: 4, align: 'center', style: 'margin-top:2px' },
          {
            default: () => [
              h('span', { style: 'font-size:11px; color:#64748b' }, row.driver),
              level === 'os-critical'
                ? h(
                    NTag,
                    { size: 'tiny', type: 'warning', bordered: false },
                    { default: () => '系统保护' }
                  )
                : null,
              level === 'platform-core'
                ? h(
                    NTag,
                    { size: 'tiny', type: 'info', bordered: false },
                    { default: () => '平台核心' }
                  )
                : null,
            ],
          }
        ),
      ]);
    },
  },
  {
    title: '状态',
    key: 'state',
    width: 105,
    render: (row) =>
      h(
        NTag,
        { size: 'small', type: stateTagType(row.state), bordered: false },
        { default: () => row.state }
      ),
  },
  {
    title: 'PID',
    key: 'pid',
    width: 85,
    render: (row) => h('span', { class: 'tabular-nums mono' }, row.pid > 0 ? String(row.pid) : '-'),
  },
  {
    title: '运行时长',
    key: 'uptime_sec',
    width: 110,
    render: (row) => {
      if (row.uptime_sec <= 0) return '-';
      const hVal = Math.floor(row.uptime_sec / 3600);
      const mVal = Math.floor((row.uptime_sec % 3600) / 60);
      const sVal = row.uptime_sec % 60;
      return h('span', { class: 'tabular-nums' }, `${hVal}h ${mVal}m ${sVal}s`);
    },
  },
  {
    title: '描述',
    key: 'description',
    ellipsis: { tooltip: true },
  },
  {
    title: '操作',
    key: 'actions',
    width: 270,
    render: (row) => {
      const level = getProtectionLevel(row);
      const targetName = fullProgramName(row);
      const nodeLabel = nodesStore.nodeNameMap[row.node_id] || row.node_id;
      const stopBlocked = level === 'os-critical' || level === 'platform-core';
      const restartBlocked = level === 'os-critical';

      const stopBtn = h(
        NButton,
        {
          size: 'tiny',
          secondary: true,
          type: 'warning',
          disabled: stopBlocked || row.state === 'STOPPED' || row.state === 'EXITED',
        },
        { default: () => '停止' }
      );

      const restartBtn = h(
        NButton,
        {
          size: 'tiny',
          secondary: true,
          type: 'info',
          disabled: restartBlocked,
        },
        { default: () => '重启' }
      );

      return h(
        NSpace,
        { size: 6 },
        {
          default: () => [
            canOperate.value
              ? h(
                  NButton,
                  {
                    size: 'tiny',
                    secondary: true,
                    type: 'success',
                    disabled: row.state === 'RUNNING',
                    onClick: () => runAction(row, 'start'),
                  },
                  { default: () => '启动' }
                )
              : null,
            canOperate.value
              ? stopBlocked
                ? h(NTooltip, null, {
                    trigger: () => stopBtn,
                    default: () =>
                      level === 'platform-core'
                        ? '平台核心服务禁止远程停止（防控制面中断或节点失联），仅允许确认后重启'
                        : '系统底层核心服务已锁定，禁止远程停止以防主机失联',
                  })
                : row.state === 'STOPPED' || row.state === 'EXITED'
                  ? stopBtn
                  : h(
                      NPopconfirm,
                      {
                        positiveText: '确认停止',
                        negativeText: '取消',
                        positiveButtonProps: { type: 'error' },
                        onPositiveClick: () => runAction(row, 'stop'),
                      },
                      {
                        trigger: () => stopBtn,
                        default: () =>
                          `确认停止节点 ${nodeLabel} 上的 ${targetName}？停止后该业务/服务将立即中断。`,
                      }
                    )
              : null,
            canOperate.value
              ? restartBlocked
                ? h(NTooltip, null, {
                    trigger: () => restartBtn,
                    default: () => '系统底层核心服务已锁定，禁止远程重启，请在宿主机终端谨慎操作',
                  })
                : h(
                    NPopconfirm,
                    {
                      positiveText: '确认重启',
                      negativeText: '取消',
                      positiveButtonProps: {
                        type: level === 'platform-core' ? 'warning' : 'primary',
                      },
                      onPositiveClick: () => runAction(row, 'restart'),
                    },
                    {
                      trigger: () => restartBtn,
                      default: () =>
                        level === 'platform-core'
                          ? `确认重启平台核心服务 ${targetName}（节点 ${nodeLabel}）？重启期间管理后台或该节点将短暂断连 1~3 秒。`
                          : `确认重启节点 ${nodeLabel} 上的 ${targetName}？`,
                    }
                  )
              : null,
            h(
              NButton,
              {
                size: 'tiny',
                type: 'primary',
                ghost: true,
                onClick: () => openLogDrawer(row),
              },
              { default: () => '实时日志' }
            ),
          ],
        }
      );
    },
  },
];

const configColumns: DataTableColumns<ProcessConfigItem> = [
  {
    title: '配置文件名',
    key: 'file_name',
    width: 220,
    render: (row) =>
      h('div', [
        h('div', { class: 'mono', style: 'font-weight:600; color:#e2e8f0' }, row.file_name),
        row.name && row.name !== row.file_name
          ? h('div', { style: 'font-size:11px; color:#94a3b8' }, row.name)
          : null,
      ]),
  },
  {
    title: '驱动引擎',
    key: 'driver',
    width: 115,
    render: (row) =>
      h(
        NTag,
        { size: 'small', type: row.driver === 'systemd' ? 'success' : 'info', bordered: false },
        () => row.driver
      ),
  },
  {
    title: '版本',
    key: 'version',
    width: 75,
    render: (row) => h(NTag, { size: 'small', bordered: false }, () => `v${row.version}`),
  },
  {
    title: '目标节点',
    key: 'target_selector_json',
    minWidth: 190,
    render: (row) => {
      const ids = parseTargetNodeIds(row.target_selector_json);
      if (ids.length === 0) return h('span', { style: 'color:#64748b' }, '未绑定节点');
      return h(NSpace, { size: 4, wrap: true }, () =>
        ids.map((id) =>
          h(NTag, { size: 'tiny', bordered: false }, () => nodesStore.nodeNameMap[id] || id)
        )
      );
    },
  },
  {
    title: '最近更新',
    key: 'updated_at',
    width: 190,
    render: (row) =>
      h('div', { style: 'font-size:12px; color:#94a3b8' }, [
        h('div', new Date(row.updated_at).toLocaleString()),
        h('div', `by ${row.updated_by || 'system'}`),
      ]),
  },
  {
    title: '操作',
    key: 'actions',
    width: 240,
    render: (row) =>
      canConfig.value
        ? h(NSpace, { size: 6 }, () => [
            h(
              NButton,
              {
                size: 'tiny',
                type: 'primary',
                secondary: true,
                onClick: () => openEditConfigModal(row),
              },
              () => '编辑并生效'
            ),
            h(
              NButton,
              { size: 'tiny', secondary: true, onClick: () => handleRedeployConfig(row) },
              () => '重载同步'
            ),
            h(
              NButton,
              {
                size: 'tiny',
                quaternary: true,
                type: 'error',
                onClick: () => openDeleteConfigModal(row),
              },
              () => '删除'
            ),
          ])
        : h('span', { style: 'color:#64748b; font-size:12px' }, '只读'),
  },
];

onMounted(() => {
  void Promise.all([nodesStore.refreshAll(), loadConfigs()]);
});
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">进程管控与远程托管配置</h2>
        <p class="page-subtitle">
          支持 Supervisor（Unix Socket）与 Systemd
          远程启停、托管配置增删改原子下发并立即重载生效、实时日志流
        </p>
      </div>
      <NSpace>
        <NButton
          size="small"
          secondary
          @click="
            nodesStore.refreshProcesses();
            loadConfigs();
          "
          >刷新</NButton
        >
        <NPopconfirm
          v-if="canOperate"
          positive-text="确认重载"
          negative-text="取消"
          @positive-click="handleReloadSelectedNode()"
        >
          <template #trigger>
            <NButton size="small" secondary>重载配置 (Reload)</NButton>
          </template>
          {{
            selectedNodeId
              ? `确认对节点 ${nodesStore.nodeNameMap[selectedNodeId] || selectedNodeId} 执行配置重载？`
              : `当前未指定单节点，确认对全部 ${nodesStore.onlineNodes.length} 台在线节点广播执行配置重载？`
          }}
        </NPopconfirm>
        <NButton v-if="canConfig" size="small" type="primary" @click="openCreateConfigModal"
          >新增远程托管配置</NButton
        >
      </NSpace>
    </div>

    <NTabs v-model:value="activeTab" type="line" animated>
      <NTabPane name="processes" :tab="`运行进程列表 (${filteredProcesses.length})`">
        <NCard size="small">
          <NSpace style="margin-bottom: 14px" align="center" justify="space-between">
            <NSpace align="center">
              <NSelect
                v-model:value="selectedNodeId"
                clearable
                placeholder="按节点筛选"
                style="width: 210px"
                :options="nodeOptions"
              />
              <NSelect
                v-model:value="driverFilter"
                clearable
                placeholder="按引擎筛选"
                style="width: 135px"
                :options="[
                  { label: 'supervisor', value: 'supervisor' },
                  { label: 'systemd', value: 'systemd' },
                  { label: 'mock', value: 'mock' },
                ]"
              />
              <NSelect
                v-model:value="stateFilter"
                clearable
                placeholder="按状态筛选"
                style="width: 135px"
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
                style="width: 220px"
              />
            </NSpace>
            <NSpace align="center" :size="8">
              <NSwitch v-model:value="hideSystemUnits" size="small" />
              <span style="font-size: 12px; color: #94a3b8">
                隐藏系统底层服务
                <template v-if="hideSystemUnits && hiddenSystemUnitCount > 0">
                  （已隐藏 {{ hiddenSystemUnitCount }} 项）
                </template>
              </span>
            </NSpace>
          </NSpace>

          <NDataTable
            :columns="columns"
            :data="filteredProcesses"
            :row-key="(r: NodeProcess) => `${r.node_id}:${r.driver}:${r.name}`"
            size="small"
          />
        </NCard>
      </NTabPane>

      <NTabPane name="configs" :tab="`远程托管配置 (${processConfigs.length})`">
        <NCard size="small">
          <NSpace style="margin-bottom: 14px" justify="space-between" align="center">
            <NSpace align="center">
              <NSelect
                v-model:value="configDriverFilter"
                clearable
                placeholder="按引擎筛选"
                style="width: 160px"
                :options="[
                  { label: 'supervisor', value: 'supervisor' },
                  { label: 'systemd', value: 'systemd' },
                ]"
              />
              <span style="font-size: 12px; color: #94a3b8">
                新增/编辑/删除远程配置将自动执行 <code>supervisorctl reread + update</code> 或
                <code>systemctl daemon-reload</code> 立即生效，并记入 Diff 审计。
              </span>
            </NSpace>
            <NButton v-if="canConfig" size="small" type="primary" @click="openCreateConfigModal"
              >新增配置</NButton
            >
          </NSpace>

          <NDataTable
            :columns="configColumns"
            :data="filteredConfigs"
            :loading="loadingConfigs"
            :row-key="(r: ProcessConfigItem) => r.id"
            size="small"
          />
        </NCard>
      </NTabPane>
    </NTabs>

    <!-- Create / Edit & Deploy Managed Config Modal -->
    <NModal
      v-model:show="configModalOpen"
      preset="card"
      :title="
        configEditing
          ? `编辑远程托管配置 · ${configForm.fileName}`
          : '新增远程托管配置并立即重载生效'
      "
      style="width: 680px"
    >
      <NAlert type="info" :bordered="false" style="margin-bottom: 12px">
        <template v-if="configForm.driver === 'systemd'">
          原子写入
          <code>/etc/systemd/system/{{ configForm.fileName || '*.service' }}</code> 并立即执行
          <code>systemctl daemon-reload</code> + <code>try-restart</code> 使变更生效。
        </template>
        <template v-else>
          原子写入 Supervisor 托管目录 <code>{{ configForm.fileName || '*.conf' }}</code> 并立即执行
          <code>reread + update</code>（新增/变更自动重载，删除自动停止并移除进程组）。
        </template>
      </NAlert>

      <NForm label-placement="top">
        <NFormItem label="目标节点" required>
          <NSelect
            v-model:value="configForm.nodeIds"
            multiple
            :options="nodeOptions"
            placeholder="选择一台或多台在线节点"
          />
        </NFormItem>
        <div style="display: grid; grid-template-columns: 160px 1fr 1fr; gap: 12px">
          <NFormItem label="驱动引擎">
            <NSelect
              :value="configForm.driver"
              :disabled="configEditing"
              :options="[
                { label: 'supervisor', value: 'supervisor' },
                { label: 'systemd', value: 'systemd' },
              ]"
              @update:value="applyDriverTemplate"
            />
          </NFormItem>
          <NFormItem
            :label="
              configForm.driver === 'systemd'
                ? 'Unit 文件名 (.service)'
                : '配置文件名 (.conf / .ini)'
            "
            required
          >
            <NInput
              v-model:value="configForm.fileName"
              :disabled="configEditing"
              class="mono"
              :placeholder="
                configForm.driver === 'systemd' ? 'my-app.service' : 'order-worker.conf'
              "
            />
          </NFormItem>
          <NFormItem label="配置备注名称">
            <NInput v-model:value="configForm.name" placeholder="可选，默认同文件名" />
          </NFormItem>
        </div>
        <NFormItem label="配置正文">
          <NInput v-model:value="configForm.content" type="textarea" :rows="11" class="mono" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="configModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="deployingConfig" @click="handleDeployConfig"
            >原子写入并立即重载生效</NButton
          >
        </NSpace>
      </template>
    </NModal>

    <!-- Delete Managed Config Modal -->
    <NModal
      v-model:show="deleteModalOpen"
      preset="card"
      :title="`删除远程托管配置 · ${deleteTarget?.file_name || ''}`"
      style="width: 520px"
    >
      <NAlert type="warning" :bordered="false" style="margin-bottom: 14px">
        <template v-if="deleteApplyRemote">
          将从控制台删除该配置记录，并向目标节点下发远程删除指令：移除配置文件后立即执行
          <strong v-if="deleteTarget?.driver === 'systemd'"
            >systemctl stop / disable / rm / daemon-reload</strong
          >
          <strong v-else>rm / supervisorctl reread + update（停止并移除进程组）</strong>。
        </template>
        <template v-else>
          仅从控制台数据库删除该配置记录，不影响远程服务器上现有的文件与进程。
        </template>
      </NAlert>

      <NForm label-placement="left" label-width="140">
        <NFormItem label="同步删除远程配置">
          <NSwitch v-model:value="deleteApplyRemote" />
        </NFormItem>
        <NFormItem v-if="deleteApplyRemote" label="执行清理的目标节点">
          <NSelect
            v-model:value="deleteNodeIds"
            multiple
            :options="nodeOptions"
            placeholder="选择要删除远程配置文件的节点"
          />
        </NFormItem>
      </NForm>

      <template #footer>
        <NSpace justify="end">
          <NButton @click="deleteModalOpen = false">取消</NButton>
          <NButton
            type="error"
            :disabled="deleteApplyRemote && deleteNodeIds.length === 0"
            :loading="deletingConfig"
            @click="confirmDeleteConfig"
          >
            {{ deleteApplyRemote ? '确认删除并立即重载' : '仅删除记录' }}
          </NButton>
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
