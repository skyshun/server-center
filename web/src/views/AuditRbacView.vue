<script setup lang="ts">
import { computed, h, onMounted, onUnmounted, reactive, ref } from 'vue';
import {
  type DataTableColumns,
  NButton,
  NCard,
  NCheckbox,
  NCheckboxGroup,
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
  NTabPane,
  NTabs,
  NTag,
  useMessage,
} from 'naive-ui';
import {
  apiCreateRole,
  apiCreateUser,
  apiDeleteRole,
  apiDeleteUser,
  apiGetAuditLog,
  apiListAuditLogs,
  apiListPermissions,
  apiListRoles,
  apiListUsers,
  apiUpdateRole,
  apiUpdateUser,
  type AuditLogItem,
  type PermissionMeta,
  type RoleItem,
  type User,
} from '@/api/client';
import DiffViewer from '@/components/DiffViewer.vue';
import { onRealtimeEvent } from '@/composables/useRealtimeStream';
import { useAuthStore } from '@/stores/auth';

const message = useMessage();
const authStore = useAuthStore();

const activeTab = ref<'audit' | 'roles' | 'users'>('audit');
const loadingAudit = ref(false);
const loadingRoles = ref(false);
const loadingUsers = ref(false);

const auditLogs = ref<AuditLogItem[]>([]);
const auditTotal = ref(0);
const roles = ref<RoleItem[]>([]);
const users = ref<User[]>([]);
const permissionCatalog = ref<PermissionMeta[]>([]);

const canReadRBAC = computed(() => authStore.hasPermission('rbac:read'));
const canWriteRBAC = computed(() => authStore.hasPermission('rbac:write'));

// Audit filters
const auditModule = ref<string | null>(null);
const auditResult = ref<string | null>(null);
const auditKeyword = ref('');

// Audit Diff Drawer
const diffDrawerOpen = ref(false);
const activeAudit = ref<AuditLogItem | null>(null);

// Role modal
const roleModalOpen = ref(false);
const savingRole = ref(false);
const editingRoleId = ref<number | null>(null);
const editingRoleBuiltin = ref(false);
const roleForm = reactive({
  name: '',
  display_name: '',
  description: '',
  permissions: [] as string[],
  nodeSelectorText: '',
});

// User modal
const userModalOpen = ref(false);
const savingUser = ref(false);
const editingUserId = ref<number | null>(null);
const userForm = reactive({
  username: '',
  display_name: '',
  email: '',
  password: '',
  role: 'viewer',
  status: 'ACTIVE',
  nodeSelectorText: '',
});

const roleSelectOptions = computed(() =>
  roles.value.map((r) => ({
    label: `${r.display_name} (${r.name})`,
    value: r.name,
  }))
);

function parseLabels(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const part of raw.split(/\r?\n|,/)) {
    const t = part.trim();
    if (!t) continue;
    const idx = t.indexOf('=');
    if (idx > 0) {
      const k = t.slice(0, idx).trim();
      const v = t.slice(idx + 1).trim();
      if (k) out[k] = v;
    }
  }
  return out;
}

function formatLabels(map?: Record<string, string>): string {
  if (!map || Object.keys(map).length === 0) return '';
  return Object.entries(map)
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
}

function formatTime(iso?: string): string {
  if (!iso) return '-';
  return new Date(iso).toLocaleString();
}

function resultTagType(st: string): 'success' | 'error' | 'warning' | 'info' {
  if (st === 'SUCCEEDED') return 'success';
  if (st === 'DENIED') return 'error';
  if (st === 'FAILED') return 'warning';
  return 'info';
}

async function fetchAuditLogs() {
  loadingAudit.value = true;
  try {
    const res = await apiListAuditLogs({
      module: auditModule.value || undefined,
      result_status: auditResult.value || undefined,
      q: auditKeyword.value.trim() || undefined,
      limit: 100,
    });
    auditLogs.value = res.items ?? [];
    auditTotal.value = res.total ?? 0;
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载审计日志失败');
  } finally {
    loadingAudit.value = false;
  }
}

async function fetchRBAC() {
  if (!canReadRBAC.value) return;
  loadingRoles.value = true;
  loadingUsers.value = true;
  try {
    const [r, u, p] = await Promise.all([apiListRoles(), apiListUsers(), apiListPermissions()]);
    roles.value = r;
    users.value = u;
    permissionCatalog.value = p;
  } catch (err: any) {
    message.error(err?.response?.data?.error || '加载 RBAC 数据失败');
  } finally {
    loadingRoles.value = false;
    loadingUsers.value = false;
  }
}

async function openAuditDiff(row: AuditLogItem) {
  activeAudit.value = row;
  diffDrawerOpen.value = true;
  try {
    activeAudit.value = await apiGetAuditLog(row.id);
  } catch {
    // Keep table row snapshot
  }
}

// --- Role CRUD ---

function openCreateRole() {
  editingRoleId.value = null;
  editingRoleBuiltin.value = false;
  Object.assign(roleForm, {
    name: '',
    display_name: '',
    description: '',
    permissions: ['node:read', 'process:read', 'cron:read', 'audit:read'],
    nodeSelectorText: 'env=staging',
  });
  roleModalOpen.value = true;
}

function openEditRole(role: RoleItem) {
  editingRoleId.value = role.id;
  editingRoleBuiltin.value = role.is_builtin;
  Object.assign(roleForm, {
    name: role.name,
    display_name: role.display_name,
    description: role.description,
    permissions: [...(role.permissions ?? [])],
    nodeSelectorText: formatLabels(role.node_selector),
  });
  roleModalOpen.value = true;
}

async function handleSaveRole() {
  if (!editingRoleId.value && !roleForm.name.trim()) {
    message.warning('请输入角色英文标识');
    return;
  }
  savingRole.value = true;
  try {
    const nodeSelector = parseLabels(roleForm.nodeSelectorText);
    if (editingRoleId.value) {
      await apiUpdateRole(editingRoleId.value, {
        display_name: roleForm.display_name.trim(),
        description: roleForm.description.trim(),
        permissions: roleForm.permissions,
        node_selector: nodeSelector,
      });
      message.success('角色授权与节点作用域已更新');
    } else {
      await apiCreateRole({
        name: roleForm.name.trim(),
        display_name: roleForm.display_name.trim() || roleForm.name.trim(),
        description: roleForm.description.trim(),
        permissions: roleForm.permissions,
        node_selector: nodeSelector,
      });
      message.success('自定义角色已创建');
    }
    roleModalOpen.value = false;
    await fetchRBAC();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '保存角色失败');
  } finally {
    savingRole.value = false;
  }
}

async function handleDeleteRole(role: RoleItem) {
  try {
    await apiDeleteRole(role.id);
    message.success(`已删除角色 ${role.name}`);
    await fetchRBAC();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '删除角色失败');
  }
}

// --- User CRUD ---

function openCreateUser() {
  editingUserId.value = null;
  Object.assign(userForm, {
    username: '',
    display_name: '',
    email: '',
    password: '',
    role: 'ops_engineer',
    status: 'ACTIVE',
    nodeSelectorText: '',
  });
  userModalOpen.value = true;
}

function openEditUser(u: User) {
  editingUserId.value = u.id;
  Object.assign(userForm, {
    username: u.username,
    display_name: u.display_name || '',
    email: u.email || '',
    password: '',
    role: u.role,
    status: u.status || 'ACTIVE',
    nodeSelectorText: formatLabels(u.node_selector),
  });
  userModalOpen.value = true;
}

async function handleSaveUser() {
  if (!editingUserId.value && (!userForm.username.trim() || !userForm.password.trim())) {
    message.warning('请填写用户名和初始密码');
    return;
  }
  savingUser.value = true;
  try {
    const nodeSelector = parseLabels(userForm.nodeSelectorText);
    if (editingUserId.value) {
      await apiUpdateUser(editingUserId.value, {
        display_name: userForm.display_name.trim(),
        email: userForm.email.trim(),
        password: userForm.password.trim() || undefined,
        role: userForm.role,
        status: userForm.status,
        node_selector: nodeSelector,
      });
      message.success('用户授权已更新');
    } else {
      await apiCreateUser({
        username: userForm.username.trim(),
        display_name: userForm.display_name.trim() || userForm.username.trim(),
        email: userForm.email.trim(),
        password: userForm.password,
        role: userForm.role,
        status: userForm.status,
        node_selector: nodeSelector,
      });
      message.success('运维用户已创建');
    }
    userModalOpen.value = false;
    await fetchRBAC();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '保存用户失败');
  } finally {
    savingUser.value = false;
  }
}

async function handleDeleteUser(u: User) {
  try {
    await apiDeleteUser(u.id);
    message.success(`已删除用户 ${u.username}`);
    await fetchRBAC();
  } catch (err: any) {
    message.error(err?.response?.data?.error || '删除用户失败');
  }
}

const auditColumns = computed<DataTableColumns<AuditLogItem>>(() => [
  {
    title: '时间',
    key: 'created_at',
    width: 170,
    render: (r) =>
      h('span', { class: 'tabular-nums', style: 'font-size: 12px' }, formatTime(r.created_at)),
  },
  {
    title: '操作人 / IP',
    key: 'operator',
    width: 155,
    render: (r) =>
      h('div', [
        h('div', { style: 'font-weight: 600' }, r.operator_name),
        h('div', { style: 'font-size: 12px; color: #94a3b8' }, r.source_ip),
      ]),
  },
  {
    title: '模块 / 动作',
    key: 'action',
    width: 220,
    render: (r) =>
      h(NSpace, { size: 6, align: 'center' }, () => [
        h(NTag, { size: 'small', type: 'info', bordered: false }, () => r.module),
        h('span', { class: 'mono', style: 'font-size: 12px' }, r.action),
      ]),
  },
  { title: '目标摘要', key: 'target_summary', minWidth: 200, ellipsis: { tooltip: true } },
  {
    title: '结果',
    key: 'result_status',
    width: 105,
    render: (r) =>
      h(
        NTag,
        { size: 'small', type: resultTagType(r.result_status), bordered: false },
        () => r.result_status
      ),
  },
  {
    title: 'Trace ID',
    key: 'trace_id',
    width: 145,
    ellipsis: { tooltip: true },
    render: (r) =>
      h('span', { class: 'mono', style: 'font-size: 11.5px; color: #94a3b8' }, r.trace_id),
  },
  {
    title: '变更审计',
    key: 'diff',
    width: 110,
    render: (r) =>
      h(
        NButton,
        {
          size: 'tiny',
          type: r.diff_text ? 'primary' : 'default',
          secondary: true,
          onClick: () => openAuditDiff(r),
        },
        () => (r.diff_text ? '查看 Diff' : '查看详情')
      ),
  },
]);

const roleColumns = computed<DataTableColumns<RoleItem>>(() => [
  {
    title: '角色名称',
    key: 'name',
    width: 190,
    render: (r) =>
      h('div', [
        h('div', { style: 'font-weight: 600' }, `${r.display_name} (${r.name})`),
        r.is_builtin
          ? h(NTag, { size: 'tiny', type: 'info', bordered: false }, () => '内置角色')
          : null,
      ]),
  },
  { title: '说明', key: 'description', minWidth: 180, ellipsis: { tooltip: true } },
  {
    title: '节点标签作用域 (Node Scope)',
    key: 'node_selector',
    width: 210,
    render: (r) => {
      const entries = Object.entries(r.node_selector ?? {});
      if (entries.length === 0)
        return h(NTag, { size: 'small', type: 'success', bordered: false }, () => '全部节点 (*)');
      return h(NSpace, { size: 4, wrap: true }, () =>
        entries.map(([k, v]) =>
          h(NTag, { size: 'small', type: 'warning', bordered: false }, () => `${k}=${v}`)
        )
      );
    },
  },
  {
    title: '权限码数量',
    key: 'permissions',
    width: 120,
    render: (r) =>
      r.permissions?.includes('*')
        ? h(NTag, { size: 'small', type: 'error', bordered: false }, () => '全局通配 *')
        : `${r.permissions?.length ?? 0} 项权限`,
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
            disabled: !canWriteRBAC.value,
            onClick: () => openEditRole(r),
          },
          () => '编辑'
        ),
        !r.is_builtin
          ? h(
              NPopconfirm,
              { onPositiveClick: () => handleDeleteRole(r) },
              {
                trigger: () =>
                  h(
                    NButton,
                    {
                      size: 'tiny',
                      type: 'error',
                      quaternary: true,
                      disabled: !canWriteRBAC.value,
                    },
                    () => '删除'
                  ),
                default: () => `确认删除自定义角色「${r.name}」？`,
              }
            )
          : null,
      ]),
  },
]);

const userColumns = computed<DataTableColumns<User>>(() => [
  { title: 'ID', key: 'id', width: 60 },
  {
    title: '用户名 / 昵称',
    key: 'username',
    minWidth: 170,
    render: (u) => `${u.username} (${u.display_name || '-'})`,
  },
  {
    title: '角色',
    key: 'role',
    width: 145,
    render: (u) =>
      h(
        NTag,
        { size: 'small', type: u.role === 'super_admin' ? 'error' : 'info', bordered: false },
        () => u.role
      ),
  },
  {
    title: '附加节点作用域',
    key: 'node_selector',
    width: 200,
    render: (u) => {
      const entries = Object.entries(u.node_selector ?? {});
      if (entries.length === 0)
        return h('span', { style: 'color: #64748b; font-size: 12px' }, '继承角色作用域');
      return h(NSpace, { size: 4, wrap: true }, () =>
        entries.map(([k, v]) =>
          h(NTag, { size: 'small', type: 'warning', bordered: false }, () => `${k}=${v}`)
        )
      );
    },
  },
  {
    title: '状态',
    key: 'status',
    width: 90,
    render: (u) =>
      h(
        NTag,
        { size: 'small', type: u.status === 'ACTIVE' ? 'success' : 'error', bordered: false },
        () => u.status
      ),
  },
  {
    title: '最近登录',
    key: 'last_login_at',
    width: 170,
    render: (u) =>
      h('span', { class: 'tabular-nums', style: 'font-size: 12px' }, formatTime(u.last_login_at)),
  },
  {
    title: '操作',
    key: 'actions',
    width: 140,
    render: (u) =>
      h(NSpace, { size: 6 }, () => [
        h(
          NButton,
          {
            size: 'tiny',
            secondary: true,
            disabled: !canWriteRBAC.value,
            onClick: () => openEditUser(u),
          },
          () => '编辑'
        ),
        u.id !== authStore.user?.id
          ? h(
              NPopconfirm,
              { onPositiveClick: () => handleDeleteUser(u) },
              {
                trigger: () =>
                  h(
                    NButton,
                    {
                      size: 'tiny',
                      type: 'error',
                      quaternary: true,
                      disabled: !canWriteRBAC.value,
                    },
                    () => '删除'
                  ),
                default: () => `确认删除用户「${u.username}」？`,
              }
            )
          : null,
      ]),
  },
]);

let offAudit: (() => void) | null = null;

onMounted(() => {
  void fetchAuditLogs();
  void fetchRBAC();
  offAudit = onRealtimeEvent('audit.appended', () => {
    void fetchAuditLogs();
  });
});

onUnmounted(() => {
  if (offAudit) offAudit();
});
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2 class="page-title">安全审计台与 RBAC 授权</h2>
        <p class="page-subtitle">
          不可篡改只追加操作审计 · 敏感凭据自动脱敏 + Unified Diff 高亮 ·
          二维权限码与节点标签作用域隔离
        </p>
      </div>
      <NSpace>
        <NButton
          secondary
          @click="
            fetchAuditLogs();
            fetchRBAC();
          "
          >刷新</NButton
        >
        <NButton v-if="canWriteRBAC" secondary type="info" @click="openCreateRole"
          >新建角色</NButton
        >
        <NButton v-if="canWriteRBAC" type="primary" @click="openCreateUser">新建用户</NButton>
      </NSpace>
    </div>

    <NCard :bordered="false">
      <NTabs v-model:value="activeTab" type="line">
        <NTabPane name="audit" :tab="`不可篡改操作审计 (${auditTotal})`">
          <NSpace style="margin-bottom: 14px" :size="10">
            <NSelect
              v-model:value="auditModule"
              :options="[
                { label: 'NODE', value: 'NODE' },
                { label: 'PROCESS', value: 'PROCESS' },
                { label: 'CRON', value: 'CRON' },
                { label: 'ALERT', value: 'ALERT' },
                { label: 'RBAC', value: 'RBAC' },
                { label: 'QUEUE', value: 'QUEUE' },
              ]"
              placeholder="模块"
              clearable
              style="width: 140px"
              @update:value="fetchAuditLogs"
            />
            <NSelect
              v-model:value="auditResult"
              :options="[
                { label: 'SUCCEEDED', value: 'SUCCEEDED' },
                { label: 'FAILED', value: 'FAILED' },
                { label: 'DENIED (越权拦截)', value: 'DENIED' },
              ]"
              placeholder="结果状态"
              clearable
              style="width: 175px"
              @update:value="fetchAuditLogs"
            />
            <NInput
              v-model:value="auditKeyword"
              placeholder="搜索目标摘要 / 操作人 / TraceID"
              clearable
              style="width: 260px"
              @keyup.enter="fetchAuditLogs"
            />
            <NButton secondary @click="fetchAuditLogs">查询</NButton>
          </NSpace>

          <NDataTable
            :columns="auditColumns"
            :data="auditLogs"
            :loading="loadingAudit"
            :row-key="(r: AuditLogItem) => r.id"
            size="small"
            :scroll-x="1100"
          />
        </NTabPane>

        <NTabPane v-if="canReadRBAC" name="roles" :tab="`角色与节点作用域 (${roles.length})`">
          <NDataTable
            :columns="roleColumns"
            :data="roles"
            :loading="loadingRoles"
            :row-key="(r: RoleItem) => r.id"
            size="small"
            :scroll-x="920"
          />
        </NTabPane>

        <NTabPane v-if="canReadRBAC" name="users" :tab="`运维用户 (${users.length})`">
          <NDataTable
            :columns="userColumns"
            :data="users"
            :loading="loadingUsers"
            :row-key="(u: User) => u.id"
            size="small"
            :scroll-x="960"
          />
        </NTabPane>
      </NTabs>
    </NCard>

    <!-- Audit Diff Drawer -->
    <NDrawer v-model:show="diffDrawerOpen" width="820">
      <NDrawerContent
        :title="`审计变更详情 #${activeAudit?.id || ''} · ${activeAudit?.action || ''}`"
        closable
      >
        <template v-if="activeAudit">
          <NSpace style="margin-bottom: 14px" wrap>
            <NTag :type="resultTagType(activeAudit.result_status)" :bordered="false">{{
              activeAudit.result_status
            }}</NTag>
            <NTag type="info" :bordered="false">{{ activeAudit.module }}</NTag>
            <NTag :bordered="false">操作人: {{ activeAudit.operator_name }}</NTag>
            <NTag :bordered="false">IP: {{ activeAudit.source_ip }}</NTag>
            <NTag :bordered="false" class="mono">Trace: {{ activeAudit.trace_id }}</NTag>
          </NSpace>
          <div style="margin-bottom: 14px; font-size: 13px; color: #cbd5e1">
            目标摘要：<strong>{{ activeAudit.target_summary }}</strong> ·
            {{ formatTime(activeAudit.created_at) }}
          </div>

          <DiffViewer
            :diff-text="activeAudit.diff_text"
            :before-json="activeAudit.before_json"
            :after-json="activeAudit.after_json"
          />
        </template>
      </NDrawerContent>
    </NDrawer>

    <!-- Role Modal -->
    <NModal
      v-model:show="roleModalOpen"
      preset="card"
      :title="editingRoleId ? `编辑角色 · ${roleForm.name}` : '新建自定义 RBAC 角色'"
      style="width: 700px; max-width: 95vw"
    >
      <NForm label-placement="left" label-width="115">
        <NFormItem label="角色标识" required>
          <NInput
            v-model:value="roleForm.name"
            :disabled="Boolean(editingRoleId)"
            placeholder="例如：staging_ops"
          />
        </NFormItem>
        <NFormItem label="显示名称">
          <NInput v-model:value="roleForm.display_name" placeholder="例如：测试环境运维" />
        </NFormItem>
        <NFormItem label="角色描述">
          <NInput v-model:value="roleForm.description" placeholder="说明该角色的职责边界" />
        </NFormItem>
        <NFormItem label="节点标签作用域">
          <NInput
            v-model:value="roleForm.nodeSelectorText"
            type="textarea"
            :rows="2"
            class="mono"
            placeholder="每行 key=value（如 env=staging），留空则允许管理全部节点"
          />
        </NFormItem>
        <NFormItem label="功能权限码">
          <NCheckboxGroup v-model:value="roleForm.permissions">
            <div class="perm-grid">
              <NCheckbox v-for="p in permissionCatalog" :key="p.code" :value="p.code">
                <span class="mono" style="font-size: 12px">{{ p.code }}</span>
                <span style="font-size: 12px; color: #94a3b8; margin-left: 4px">{{
                  p.description
                }}</span>
              </NCheckbox>
            </div>
          </NCheckboxGroup>
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="roleModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="savingRole" @click="handleSaveRole">保存角色</NButton>
        </NSpace>
      </template>
    </NModal>

    <!-- User Modal -->
    <NModal
      v-model:show="userModalOpen"
      preset="card"
      :title="editingUserId ? `编辑用户 · ${userForm.username}` : '新建运维用户'"
      style="width: 560px; max-width: 95vw"
    >
      <NForm label-placement="left" label-width="110">
        <NFormItem label="用户名" required>
          <NInput
            v-model:value="userForm.username"
            :disabled="Boolean(editingUserId)"
            placeholder="alice"
          />
        </NFormItem>
        <NFormItem label="显示名称">
          <NInput v-model:value="userForm.display_name" placeholder="Alice" />
        </NFormItem>
        <NFormItem label="邮箱">
          <NInput v-model:value="userForm.email" placeholder="alice@example.com" />
        </NFormItem>
        <NFormItem :label="editingUserId ? '重置密码' : '登录密码'" :required="!editingUserId">
          <NInput
            v-model:value="userForm.password"
            type="password"
            show-password-on="click"
            :placeholder="editingUserId ? '留空则保持原密码不变' : '请输入初始密码'"
          />
        </NFormItem>
        <NFormItem label="绑定角色">
          <NSelect v-model:value="userForm.role" :options="roleSelectOptions" />
        </NFormItem>
        <NFormItem label="账号状态">
          <NSelect
            v-model:value="userForm.status"
            :options="[
              { label: 'ACTIVE (启用)', value: 'ACTIVE' },
              { label: 'DISABLED (禁用)', value: 'DISABLED' },
            ]"
          />
        </NFormItem>
        <NFormItem label="附加节点作用域">
          <NInput
            v-model:value="userForm.nodeSelectorText"
            type="textarea"
            :rows="2"
            class="mono"
            placeholder="可选，每行 key=value，叠加在角色节点作用域之上"
          />
        </NFormItem>
      </NForm>
      <template #footer>
        <NSpace justify="end">
          <NButton @click="userModalOpen = false">取消</NButton>
          <NButton type="primary" :loading="savingUser" @click="handleSaveUser">保存用户</NButton>
        </NSpace>
      </template>
    </NModal>
  </div>
</template>

<style scoped>
.perm-grid {
  display: grid;
  grid-template-columns: repeat(1, minmax(0, 1fr));
  gap: 8px;
  max-height: 280px;
  overflow: auto;
  padding: 8px;
  border: 1px solid #1f2937;
  border-radius: 6px;
  background: #090e1a;
  width: 100%;
}
</style>
