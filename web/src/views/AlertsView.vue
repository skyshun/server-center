<script setup lang="ts">
import { computed, h, onMounted, onUnmounted, reactive, ref } from 'vue';
import {
  type DataTableColumns,
  NButton,
  NCard,
  NCheckbox,
  NDataTable,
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
  apiCreateAlertChannel,
  apiCreateAlertRule,
  apiDeleteAlertChannel,
  apiDeleteAlertRule,
  apiListAlertChannels,
  apiListAlertEvents,
  apiListAlertRules,
  apiResolveAlertEvent,
  apiTestAlertChannel,
  apiToggleAlertRule,
  apiUpdateAlertChannel,
  apiUpdateAlertRule,
  type AlertChannelConfig,
  type AlertChannelItem,
  type AlertEventItem,
  type AlertMuteWindow,
  type AlertRuleItem,
} from '@/api/client';
import { onRealtimeEvent } from '@/composables/useRealtimeStream';
import { useAuthStore } from '@/stores/auth';

const message = useMessage();
const authStore = useAuthStore();

const activeTab = ref<'events' | 'rules' | 'channels'>('events');
const loadingEvents = ref(false);
const loadingRules = ref(false);
const loadingChannels = ref(false);

const events = ref<AlertEventItem[]>([]);
const eventsTotal = ref(0);
const rules = ref<AlertRuleItem[]>([]);
const channels = ref<AlertChannelItem[]>([]);

const eventStatusFilter = ref<string | null>(null);
const eventSeverityFilter = ref<string | null>(null);
const eventTargetFilter = ref<string | null>(null);

const canWriteAlert = computed(() => authStore.hasPermission('alert:write'));

const channelTypeOptions = [
  { label: '飞书 (Feishu)', value: 'feishu' },
  { label: '企业微信 (WeCom)', value: 'wecom' },
  { label: '钉钉 (DingTalk HMAC-SHA256)', value: 'dingtalk' },
  { label: '通用 Webhook', value: 'webhook' },
  { label: 'SMTP 邮件', value: 'email' },
];

const targetTypeOptions = [
  { label: 'NODE_OFFLINE (节点离线)', value: 'NODE_OFFLINE' },
  { label: 'NODE_HIGH_LOAD (节点高负载/资源)', value: 'NODE_HIGH_LOAD' },
  { label: 'PROC_FATAL (进程 FATAL)', value: 'PROC_FATAL' },
  { label: 'CRON_FAILED (Cron 失败/超时)', value: 'CRON_FAILED' },
  { label: 'QUEUE_BACKLOG (队列积压)', value: 'QUEUE_BACKLOG' },
];

const metricOptions = [
  { label: 'load1 (1分钟平均负载)', value: 'load1' },
  { label: 'cpu_pct (CPU 使用率 %)', value: 'cpu_pct' },
  { label: 'mem_pct (内存使用率 %)', value: 'mem_pct' },
  { label: 'disk_pct (磁盘使用率 %)', value: 'disk_pct' },
];

const severityOptions = [
  { label: 'CRITICAL', value: 'CRITICAL' },
  { label: 'WARN', value: 'WARN' },
  { label: 'INFO', value: 'INFO' },
];

const channelSelectOptions = computed(() =>
  channels.value.map((c) => ({
    label: `${c.name} (${c.type})`,
    value: c.id,
  }))
);

// Channel modal state
const channelModalOpen = ref(false);
const savingChannel = ref(false);
const editingChannelId = ref<number | null>(null);
const chForm = reactive({
  name: '',
  type: 'dingtalk',
  webhook_url: '',
  secret: '',
  smtp_host: '',
  smtp_port: 587,
  smtp_username: '',
  smtp_password: '',
  from: '',
  toText: '',
  use_tls: true,
  template_body: '',
  enabled: true,
});

// Rule modal state
const ruleModalOpen = ref(false);
const savingRule = ref(false);
const editingRuleId = ref<number | null>(null);
const ruleForm = reactive({
  name: '',
  target_type: 'NODE_OFFLINE',
  metric: 'load1',
  threshold: 4,
  duration_sec: 0,
  process_pattern: '',
  queue_pattern: '',
  include_timeout: true,
  severity: 'CRITICAL',
  cooldown_sec: 600,
  channel_ids: [] as number[],
  muteEnabled: false,
  muteName: '夜间维护静默窗',
  muteStartTime: '23:00',
  muteEndTime: '06:00',
  muteTimezone: 'Asia/Shanghai',
  enabled: true,
});

function formatTime(iso?: string): string {
  if (!iso) return '-';
  return new Date(iso).toLocaleString();
}

function eventStatusType(st: string): 'error' | 'success' | 'warning' | 'default' {
  if (st === 'FIRING') return 'error';
  if (st === 'RESOLVED') return 'success';
  if (st === 'SILENCED') return 'warning';
  return 'default';
}

function severityTagType(sev: string): 'error' | 'warning' | 'info' {
  if (sev === 'CRITICAL') return 'error';
  if (sev === 'WARN') return 'warning';
  return 'info';
}

async function fetchEvents() {
  loadingEvents.value = true;
  try {
    const res = await apiListAlertEvents({
      status: eventStatusFilter.value || undefined,
      severity: eventSeverityFilter.value || undefined,
      target_type: eventTargetFilter.value || undefined,
      limit: 100,
    });
    events.value = res.items ?? [];
    eventsTotal.value = res.total ?? 0;
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载告警事件失败');
  } finally {
    loadingEvents.value = false;
  }
}

async function fetchRules() {
  loadingRules.value = true;
  try {
    rules.value = await apiListAlertRules();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载告警规则失败');
  } finally {
    loadingRules.value = false;
  }
}

async function fetchChannels() {
  loadingChannels.value = true;
  try {
    channels.value = await apiListAlertChannels();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载告警渠道失败');
  } finally {
    loadingChannels.value = false;
  }
}

async function handleResolveEvent(ev: AlertEventItem) {
  try {
    await apiResolveAlertEvent(ev.id);
    message.success(`告警事件 #${ev.id} 已标记恢复`);
    await fetchEvents();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '恢复操作失败');
  }
}

// --- Channel CRUD ---

function openCreateChannel() {
  editingChannelId.value = null;
  Object.assign(chForm, {
    name: '',
    type: 'dingtalk',
    webhook_url: '',
    secret: '',
    smtp_host: '',
    smtp_port: 587,
    smtp_username: '',
    smtp_password: '',
    from: '',
    toText: '',
    use_tls: true,
    template_body: '',
    enabled: true,
  });
  channelModalOpen.value = true;
}

function openEditChannel(ch: AlertChannelItem) {
  editingChannelId.value = ch.id;
  const cfg = ch.config ?? {};
  Object.assign(chForm, {
    name: ch.name,
    type: ch.type,
    webhook_url: cfg.webhook_url || '',
    secret: cfg.secret || '',
    smtp_host: cfg.smtp_host || '',
    smtp_port: cfg.smtp_port || 587,
    smtp_username: cfg.smtp_username || '',
    smtp_password: cfg.smtp_password || '',
    from: cfg.from || '',
    toText: (cfg.to ?? []).join(', '),
    use_tls: cfg.use_tls ?? true,
    template_body: ch.template_body || '',
    enabled: ch.enabled,
  });
  channelModalOpen.value = true;
}

async function handleSaveChannel() {
  if (!chForm.name.trim()) {
    message.warning('请输入渠道名称');
    return;
  }
  const config: AlertChannelConfig =
    chForm.type === 'email'
      ? {
          smtp_host: chForm.smtp_host.trim(),
          smtp_port: chForm.smtp_port,
          smtp_username: chForm.smtp_username.trim(),
          smtp_password: chForm.smtp_password,
          from: chForm.from.trim(),
          to: chForm.toText
            .split(/[,;\n]/)
            .map((s) => s.trim())
            .filter(Boolean),
          use_tls: chForm.use_tls,
        }
      : {
          webhook_url: chForm.webhook_url.trim(),
          secret: chForm.secret,
        };

  savingChannel.value = true;
  try {
    const payload = {
      name: chForm.name.trim(),
      type: chForm.type,
      config,
      template_body: chForm.template_body,
      enabled: chForm.enabled,
    };
    if (editingChannelId.value) {
      await apiUpdateAlertChannel(editingChannelId.value, payload);
      message.success('告警渠道已更新（密钥加密存储）');
    } else {
      await apiCreateAlertChannel(payload);
      message.success('告警渠道已创建（密钥 AES-256-GCM 加密存储）');
    }
    channelModalOpen.value = false;
    await fetchChannels();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '保存渠道失败');
  } finally {
    savingChannel.value = false;
  }
}

async function handleTestChannel(ch: AlertChannelItem) {
  try {
    await apiTestAlertChannel(ch.id);
    message.success(`渠道「${ch.name}」连通性测试发送成功`);
  } catch (err: any) {
    message.error(err?.response?.data?.error || '测试发送失败');
  }
}

async function handleDeleteChannel(ch: AlertChannelItem) {
  try {
    await apiDeleteAlertChannel(ch.id);
    message.success(`已删除渠道「${ch.name}」`);
    await fetchChannels();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '删除渠道失败');
  }
}

// --- Rule CRUD ---

function openCreateRule() {
  editingRuleId.value = null;
  Object.assign(ruleForm, {
    name: '',
    target_type: 'NODE_OFFLINE',
    metric: 'load1',
    threshold: 4,
    duration_sec: 0,
    process_pattern: '',
    queue_pattern: '',
    include_timeout: true,
    severity: 'CRITICAL',
    cooldown_sec: 600,
    channel_ids: channels.value.length > 0 ? [channels.value[0].id] : [],
    muteEnabled: false,
    muteName: '夜间维护静默窗',
    muteStartTime: '23:00',
    muteEndTime: '06:00',
    muteTimezone: 'Asia/Shanghai',
    enabled: true,
  });
  ruleModalOpen.value = true;
}

function openEditRule(r: AlertRuleItem) {
  editingRuleId.value = r.id;
  const firstMute = r.mute_windows?.[0];
  Object.assign(ruleForm, {
    name: r.name,
    target_type: r.target_type,
    metric: r.condition?.metric || 'load1',
    threshold: r.condition?.threshold ?? 4,
    duration_sec: r.condition?.duration_sec ?? 0,
    process_pattern: r.condition?.process_pattern || '',
    queue_pattern: r.condition?.queue_pattern || '',
    include_timeout: r.condition?.include_timeout ?? true,
    severity: r.condition?.severity || 'WARN',
    cooldown_sec: r.cooldown_sec ?? 600,
    channel_ids: [...(r.channel_ids ?? [])],
    muteEnabled: Boolean(firstMute),
    muteName: firstMute?.name || '维护静默窗',
    muteStartTime: firstMute?.start_time || '23:00',
    muteEndTime: firstMute?.end_time || '06:00',
    muteTimezone: firstMute?.timezone || 'Asia/Shanghai',
    enabled: r.enabled,
  });
  ruleModalOpen.value = true;
}

async function handleSaveRule() {
  if (!ruleForm.name.trim()) {
    message.warning('请输入告警规则名称');
    return;
  }
  const muteWindows: AlertMuteWindow[] = ruleForm.muteEnabled
    ? [
        {
          name: ruleForm.muteName.trim() || '维护静默窗',
          start_time: ruleForm.muteStartTime.trim(),
          end_time: ruleForm.muteEndTime.trim(),
          timezone: ruleForm.muteTimezone.trim() || 'Asia/Shanghai',
        },
      ]
    : [];

  const payload = {
    name: ruleForm.name.trim(),
    target_type: ruleForm.target_type,
    condition: {
      metric: ruleForm.target_type === 'NODE_HIGH_LOAD' ? ruleForm.metric : undefined,
      threshold:
        ruleForm.target_type === 'NODE_HIGH_LOAD' || ruleForm.target_type === 'QUEUE_BACKLOG'
          ? ruleForm.threshold
          : undefined,
      duration_sec: ruleForm.duration_sec,
      process_pattern:
        ruleForm.target_type === 'PROC_FATAL' ? ruleForm.process_pattern.trim() : undefined,
      queue_pattern:
        ruleForm.target_type === 'QUEUE_BACKLOG' ? ruleForm.queue_pattern.trim() : undefined,
      include_timeout:
        ruleForm.target_type === 'CRON_FAILED' ? ruleForm.include_timeout : undefined,
      severity: ruleForm.severity,
    },
    cooldown_sec: ruleForm.cooldown_sec,
    mute_windows: muteWindows,
    channel_ids: ruleForm.channel_ids,
    enabled: ruleForm.enabled,
  };

  savingRule.value = true;
  try {
    if (editingRuleId.value) {
      await apiUpdateAlertRule(editingRuleId.value, payload);
      message.success('告警规则已更新');
    } else {
      await apiCreateAlertRule(payload);
      message.success('告警规则已创建');
    }
    ruleModalOpen.value = false;
    await fetchRules();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '保存告警规则失败');
  } finally {
    savingRule.value = false;
  }
}

async function handleToggleRule(r: AlertRuleItem, enabled: boolean) {
  try {
    await apiToggleAlertRule(r.id, enabled);
    r.enabled = enabled;
    message.success(enabled ? `规则「${r.name}」已启用` : `规则「${r.name}」已暂停`);
  } catch (err: any) {
    message.error(err?.response?.data?.error || '切换失败');
  }
}

async function handleDeleteRule(r: AlertRuleItem) {
  try {
    await apiDeleteAlertRule(r.id);
    message.success(`已删除规则「${r.name}」`);
    await fetchRules();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '删除规则失败');
  }
}

const eventColumns = computed<DataTableColumns<AlertEventItem>>(() => [
  { title: 'ID', key: 'id', width: 64, className: 'tabular-nums' },
  {
    title: '状态 / 级别',
    key: 'status',
    width: 155,
    render: (row) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NTag,
          { size: 'small', type: eventStatusType(row.status), bordered: false },
          () => row.status
        ),
        h(
          NTag,
          { size: 'small', type: severityTagType(row.severity), bordered: false },
          () => row.severity
        ),
      ]),
  },
  {
    title: '规则 / 类型',
    key: 'rule_name',
    width: 180,
    render: (r) => `${r.rule_name} (${r.target_type})`,
  },
  {
    title: '收敛指纹 (Fingerprint)',
    key: 'fingerprint',
    width: 210,
    ellipsis: { tooltip: true },
    render: (r) =>
      h('span', { class: 'mono', style: 'font-size: 12px; color: #38bdf8' }, r.fingerprint),
  },
  { title: '告警摘要', key: 'summary', minWidth: 240, ellipsis: { tooltip: true } },
  {
    title: '触发 / 恢复时间',
    key: 'fired_at',
    width: 175,
    render: (r) =>
      h('div', { class: 'tabular-nums', style: 'font-size: 12px' }, [
        h('div', formatTime(r.fired_at)),
        r.resolved_at
          ? h('div', { style: 'color: #34d399' }, `恢复: ${formatTime(r.resolved_at)}`)
          : null,
      ]),
  },
  {
    title: '操作',
    key: 'actions',
    width: 100,
    render: (row) =>
      row.status !== 'RESOLVED'
        ? h(
            NButton,
            {
              size: 'tiny',
              type: 'success',
              secondary: true,
              disabled: !canWriteAlert.value,
              onClick: () => handleResolveEvent(row),
            },
            () => '标记恢复'
          )
        : h('span', { style: 'color: #64748b; font-size: 12px' }, '已关闭'),
  },
]);

const ruleColumns = computed<DataTableColumns<AlertRuleItem>>(() => [
  { title: 'ID', key: 'id', width: 60 },
  { title: '规则名称', key: 'name', minWidth: 160 },
  {
    title: '监控类型',
    key: 'target_type',
    width: 155,
    render: (r) => h(NTag, { size: 'small', type: 'info', bordered: false }, () => r.target_type),
  },
  {
    title: '触发条件',
    key: 'condition',
    minWidth: 210,
    render: (r) => {
      const c = r.condition || {};
      if (r.target_type === 'NODE_HIGH_LOAD') {
        return `${c.metric || 'load1'} >= ${c.threshold} (持续 ${c.duration_sec || 0}s)`;
      }
      if (r.target_type === 'QUEUE_BACKLOG') {
        return `depth >= ${c.threshold} ${c.queue_pattern ? `(${c.queue_pattern})` : ''}`;
      }
      if (r.target_type === 'PROC_FATAL') {
        return c.process_pattern ? `进程匹配 "${c.process_pattern}" FATAL` : '任意进程 FATAL';
      }
      if (r.target_type === 'CRON_FAILED') {
        return c.include_timeout === false ? '仅 FAILED' : 'FAILED / TIMEOUT';
      }
      return '心跳超时离线';
    },
  },
  {
    title: '冷却 / 静默窗',
    key: 'cooldown',
    width: 175,
    render: (r) =>
      `${r.cooldown_sec}s · ${r.mute_windows?.length ? `${r.mute_windows[0].start_time}-${r.mute_windows[0].end_time}` : '无静默窗'}`,
  },
  {
    title: '启用',
    key: 'enabled',
    width: 76,
    render: (r) =>
      h(NSwitch, {
        value: r.enabled,
        disabled: !canWriteAlert.value,
        onUpdateValue: (val: boolean) => handleToggleRule(r, val),
      }),
  },
  {
    title: '操作',
    key: 'actions',
    width: 140,
    render: (r) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            disabled: !canWriteAlert.value,
            onClick: () => openEditRule(r),
          },
          () => '编辑'
        ),
        h(
          NPopconfirm,
          { onPositiveClick: () => handleDeleteRule(r) },
          {
            trigger: () =>
              h(
                NButton,
                { size: 'tiny', type: 'error', quaternary: true, disabled: !canWriteAlert.value },
                () => '删除'
              ),
            default: () => `确认删除告警规则「${r.name}」？`,
          }
        ),
      ]),
  },
]);

const channelColumns = computed<DataTableColumns<AlertChannelItem>>(() => [
  { title: 'ID', key: 'id', width: 60 },
  { title: '渠道名称', key: 'name', minWidth: 160 },
  {
    title: '类型',
    key: 'type',
    width: 110,
    render: (r) =>
      h(NTag, { size: 'small', type: 'info', bordered: false }, () => r.type.toUpperCase()),
  },
  {
    title: '目标地址 / 凭据状态',
    key: 'target',
    minWidth: 260,
    ellipsis: { tooltip: true },
    render: (r) => {
      const cfg = r.config;
      if (!cfg) return '-';
      if (r.type === 'email') {
        return `${cfg.smtp_host}:${cfg.smtp_port} -> ${(cfg.to ?? []).join(', ')}`;
      }
      return `${cfg.webhook_url || '-'} ${cfg.secret ? '(已加签 ******)' : ''}`;
    },
  },
  {
    title: '状态',
    key: 'enabled',
    width: 85,
    render: (r) =>
      h(NTag, { size: 'small', type: r.enabled ? 'success' : 'default', bordered: false }, () =>
        r.enabled ? '启用' : '停用'
      ),
  },
  {
    title: '操作',
    key: 'actions',
    width: 210,
    render: (r) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NButton,
          {
            size: 'tiny',
            type: 'primary',
            secondary: true,
            disabled: !canWriteAlert.value,
            onClick: () => handleTestChannel(r),
          },
          () => '发送测试'
        ),
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            disabled: !canWriteAlert.value,
            onClick: () => openEditChannel(r),
          },
          () => '编辑'
        ),
        h(
          NPopconfirm,
          { onPositiveClick: () => handleDeleteChannel(r) },
          {
            trigger: () =>
              h(
                NButton,
                { size: 'tiny', type: 'error', quaternary: true, disabled: !canWriteAlert.value },
                () => '删除'
              ),
            default: () => `确认删除告警渠道「${r.name}」？`,
          }
        ),
      ]),
  },
]);

const unsubs: Array<() => void> = [];

onMounted(() => {
  void fetchEvents();
  void fetchRules();
  void fetchChannels();

  for (const topic of ['alert.fired', 'alert.resolved', 'alert.silenced']) {
    unsubs.push(
      onRealtimeEvent(topic, () => {
        void fetchEvents();
      })
    );
  }
});

onUnmounted(() => {
  for (const off of unsubs) off();
});
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">模板化告警中心</h2>
        <p class="page-subtitle">
          飞书 / 企微 / 钉钉 HMAC-SHA256 / Webhook / 邮件 · Fingerprint 冷却收敛 ·
          维护静默窗与自动恢复
        </p>
      </div>
      <NSpace>
        <NButton
          secondary
          @click="
            fetchEvents();
            fetchRules();
            fetchChannels();
          "
          >刷新</NButton
        >
        <NButton v-if="canWriteAlert" secondary type="info" @click="openCreateChannel"
          >新增通知渠道</NButton
        >
        <NButton v-if="canWriteAlert" type="primary" @click="openCreateRule">新增告警规则</NButton>
      </NSpace>
    </div>

    <NCard :bordered="false">
      <NTabs v-model:value="activeTab" type="line">
        <NTabPane name="events" :tab="`告警事件中心 (${eventsTotal})`">
          <NSpace style="margin-bottom: 14px" :size="10">
            <NSelect
              v-model:value="eventStatusFilter"
              :options="[
                { label: 'FIRING (告警中)', value: 'FIRING' },
                { label: 'RESOLVED (已恢复)', value: 'RESOLVED' },
                { label: 'SILENCED (维护静默)', value: 'SILENCED' },
              ]"
              placeholder="事件状态"
              clearable
              style="width: 170px"
              @update:value="fetchEvents"
            />
            <NSelect
              v-model:value="eventSeverityFilter"
              :options="severityOptions"
              placeholder="级别"
              clearable
              style="width: 130px"
              @update:value="fetchEvents"
            />
            <NSelect
              v-model:value="eventTargetFilter"
              :options="targetTypeOptions"
              placeholder="规则类型"
              clearable
              style="width: 230px"
              @update:value="fetchEvents"
            />
            <NButton secondary @click="fetchEvents">查询</NButton>
          </NSpace>

          <NDataTable
            :columns="eventColumns"
            :data="events"
            :loading="loadingEvents"
            :row-key="(r: AlertEventItem) => r.id"
            size="small"
            :scroll-x="1100"
          />
        </NTabPane>

        <NTabPane name="rules" :tab="`告警规则 (${rules.length})`">
          <NDataTable
            :columns="ruleColumns"
            :data="rules"
            :loading="loadingRules"
            :row-key="(r: AlertRuleItem) => r.id"
            size="small"
            :scroll-x="960"
          />
        </NTabPane>

        <NTabPane name="channels" :tab="`通知渠道 (${channels.length})`">
          <NDataTable
            :columns="channelColumns"
            :data="channels"
            :loading="loadingChannels"
            :row-key="(r: AlertChannelItem) => r.id"
            size="small"
            :scroll-x="900"
          />
        </NTabPane>
      </NTabs>
    </NCard>

    <!-- Channel Modal -->
    <NModal
      v-model:show="channelModalOpen"
      preset="card"
      :title="editingChannelId ? `编辑通知渠道 #${editingChannelId}` : '新增通知渠道'"
      style="width: 640px; max-width: 95vw"
    >
      <NForm label-placement="left" label-width="110">
        <NFormItem label="渠道名称" required>
          <NInput v-model:value="chForm.name" placeholder="例如：核心运维钉钉群" />
        </NFormItem>
        <NFormItem label="渠道类型">
          <NSelect v-model:value="chForm.type" :options="channelTypeOptions" />
        </NFormItem>

        <template v-if="chForm.type !== 'email'">
          <NFormItem label="Webhook URL" required>
            <NInput
              v-model:value="chForm.webhook_url"
              placeholder="https://oapi.dingtalk.com/robot/send?access_token=..."
            />
          </NFormItem>
          <NFormItem label="加签 Secret">
            <NInput
              v-model:value="chForm.secret"
              type="password"
              show-password-on="click"
              placeholder="可选（钉钉 SEC... / 飞书密钥 / Webhook HMAC，留空或保持 ****** 不覆盖）"
            />
          </NFormItem>
        </template>

        <template v-else>
          <NFormItem label="SMTP 主机" required>
            <NSpace style="width: 100%">
              <NInput
                v-model:value="chForm.smtp_host"
                placeholder="smtp.example.com"
                style="width: 310px"
              />
              <NInputNumber
                v-model:value="chForm.smtp_port"
                :min="1"
                :max="65535"
                style="width: 140px"
              />
            </NSpace>
          </NFormItem>
          <NFormItem label="SMTP 凭据">
            <NSpace style="width: 100%">
              <NInput
                v-model:value="chForm.smtp_username"
                placeholder="用户名"
                style="width: 220px"
              />
              <NInput
                v-model:value="chForm.smtp_password"
                type="password"
                show-password-on="click"
                placeholder="密码/授权码"
                style="width: 230px"
              />
            </NSpace>
          </NFormItem>
          <NFormItem label="发件人 From" required>
            <NInput v-model:value="chForm.from" placeholder="ops@example.com" />
          </NFormItem>
          <NFormItem label="收件人 To" required>
            <NInput v-model:value="chForm.toText" placeholder="多个邮箱以逗号分隔" />
          </NFormItem>
          <NFormItem label="启用 TLS">
            <NSwitch v-model:value="chForm.use_tls" />
          </NFormItem>
        </template>

        <NFormItem label="自定义模板">
          <NInput
            v-model:value="chForm.template_body"
            type="textarea"
            :rows="3"
            class="mono"
            placeholder="Go text/template（留空使用内置标准运维模板，可用 {{.RuleName}} {{.Severity}} {{.Summary}} {{.Fingerprint}}）"
          />
        </NFormItem>
        <NFormItem label="启用渠道">
          <NSwitch v-model:value="chForm.enabled" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="channelModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="savingChannel" @click="handleSaveChannel"
            >保存渠道</NButton
          >
        </NSpace>
      </template>
    </NModal>

    <!-- Rule Modal -->
    <NModal
      v-model:show="ruleModalOpen"
      preset="card"
      :title="editingRuleId ? `编辑告警规则 #${editingRuleId}` : '新增告警规则'"
      style="width: 660px; max-width: 95vw"
    >
      <NForm label-placement="left" label-width="115">
        <NFormItem label="规则名称" required>
          <NInput v-model:value="ruleForm.name" placeholder="例如：生产节点心跳离线告警" />
        </NFormItem>
        <NFormItem label="监控目标类型">
          <NSelect v-model:value="ruleForm.target_type" :options="targetTypeOptions" />
        </NFormItem>
        <NFormItem label="告警级别">
          <NSelect
            v-model:value="ruleForm.severity"
            :options="severityOptions"
            style="width: 180px"
          />
        </NFormItem>

        <template v-if="ruleForm.target_type === 'NODE_HIGH_LOAD'">
          <NFormItem label="指标与阈值">
            <NSpace align="center">
              <NSelect
                v-model:value="ruleForm.metric"
                :options="metricOptions"
                style="width: 220px"
              />
              <NInputNumber
                v-model:value="ruleForm.threshold"
                :min="0.1"
                :step="0.5"
                style="width: 140px"
              />
              <NInputNumber
                v-model:value="ruleForm.duration_sec"
                :min="0"
                :max="3600"
                style="width: 140px"
              >
                <template #suffix>秒持续</template>
              </NInputNumber>
            </NSpace>
          </NFormItem>
        </template>

        <template v-if="ruleForm.target_type === 'PROC_FATAL'">
          <NFormItem label="进程名匹配">
            <NInput
              v-model:value="ruleForm.process_pattern"
              placeholder="子串匹配（留空则监控全部受管进程 FATAL）"
            />
          </NFormItem>
        </template>

        <template v-if="ruleForm.target_type === 'CRON_FAILED'">
          <NFormItem label="包含超时">
            <NCheckbox v-model:checked="ruleForm.include_timeout"
              >同时对 Cron 执行 TIMEOUT 触发告警</NCheckbox
            >
          </NFormItem>
        </template>

        <template v-if="ruleForm.target_type === 'QUEUE_BACKLOG'">
          <NFormItem label="队列名与阈值">
            <NSpace align="center">
              <NInput
                v-model:value="ruleForm.queue_pattern"
                placeholder="队列子串（可选）"
                style="width: 220px"
              />
              <NInputNumber v-model:value="ruleForm.threshold" :min="1" style="width: 180px">
                <template #suffix>条积压</template>
              </NInputNumber>
            </NSpace>
          </NFormItem>
        </template>

        <NFormItem label="收敛冷却时间">
          <NInputNumber
            v-model:value="ruleForm.cooldown_sec"
            :min="10"
            :max="86400"
            style="width: 180px"
          >
            <template #suffix>秒</template>
          </NInputNumber>
        </NFormItem>

        <NFormItem label="绑定通知渠道">
          <NSelect
            v-model:value="ruleForm.channel_ids"
            :options="channelSelectOptions"
            multiple
            placeholder="选择告警送达的通知渠道"
          />
        </NFormItem>

        <NFormItem label="维护静默窗">
          <NSpace vertical style="width: 100%" :size="8">
            <NCheckbox v-model:checked="ruleForm.muteEnabled"
              >启用每日维护静默时段（支持跨午夜，如 23:00 - 06:00）</NCheckbox
            >
            <NSpace v-if="ruleForm.muteEnabled" align="center">
              <NInput
                v-model:value="ruleForm.muteStartTime"
                placeholder="23:00"
                style="width: 100px"
              />
              <span>至</span>
              <NInput
                v-model:value="ruleForm.muteEndTime"
                placeholder="06:00"
                style="width: 100px"
              />
              <NInput
                v-model:value="ruleForm.muteTimezone"
                placeholder="Asia/Shanghai"
                style="width: 160px"
              />
            </NSpace>
          </NSpace>
        </NFormItem>

        <NFormItem label="启用规则">
          <NSwitch v-model:value="ruleForm.enabled" />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="ruleModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="savingRule" @click="handleSaveRule">保存规则</NButton>
        </NSpace>
      </template>
    </NModal>
  </div>
</template>
