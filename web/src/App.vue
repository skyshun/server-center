<script setup lang="ts">
import { computed, h, watch, type Component } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import {
  darkTheme,
  type GlobalThemeOverrides,
  type MenuOption,
  NBadge,
  NButton,
  NConfigProvider,
  NDialogProvider,
  NIcon,
  NLayout,
  NLayoutContent,
  NLayoutHeader,
  NLayoutSider,
  NMenu,
  NMessageProvider,
  NSpace,
  NTag,
  dateZhCN,
  zhCN,
} from 'naive-ui';
import {
  CloudUploadOutline,
  GridOutline,
  HardwareChipOutline,
  LayersOutline,
  ListOutline,
  LogOutOutline,
  NotificationsOutline,
  PulseOutline,
  ServerOutline,
  ShieldCheckmarkOutline,
  TimeOutline,
} from '@vicons/ionicons5';
import { useAuthStore } from '@/stores/auth';
import { useNodesStore } from '@/stores/nodes';
import { useTasksStore } from '@/stores/tasks';
import { useRealtimeStream } from '@/composables/useRealtimeStream';
import AsyncTaskDrawer from '@/components/AsyncTaskDrawer.vue';

const route = useRoute();
const router = useRouter();
const authStore = useAuthStore();
const nodesStore = useNodesStore();
const tasksStore = useTasksStore();
const realtime = useRealtimeStream();

const themeOverrides: GlobalThemeOverrides = {
  common: {
    primaryColor: '#38bdf8',
    primaryColorHover: '#7dd3fc',
    primaryColorPressed: '#0284c7',
    bodyColor: '#0b1120',
    cardColor: '#111827',
    modalColor: '#111827',
    popoverColor: '#1e293b',
    tableColor: '#111827',
    borderColor: '#1f2937',
  },
  Layout: {
    color: '#0b1120',
    siderColor: '#0f172a',
    headerColor: '#0f172a',
  },
};

function renderIcon(icon: Component) {
  return () => h(NIcon, null, { default: () => h(icon) });
}

const menuOptions: MenuOption[] = [
  { label: '资产监控大盘', key: '/dashboard', icon: renderIcon(GridOutline) },
  { label: '节点资产与接入', key: '/nodes', icon: renderIcon(ServerOutline) },
  { label: '进程管控与日志', key: '/processes', icon: renderIcon(HardwareChipOutline) },
  { label: '分布式定时任务', key: '/cron-jobs', icon: renderIcon(TimeOutline) },
  { label: '异构队列中心', key: '/queues', icon: renderIcon(LayersOutline) },
  { label: '告警中心', key: '/alerts', icon: renderIcon(NotificationsOutline) },
  { label: '灰度版本发布', key: '/releases', icon: renderIcon(CloudUploadOutline) },
  { label: '审计与 RBAC', key: '/audit-rbac', icon: renderIcon(ShieldCheckmarkOutline) },
];

const isLoginPage = computed(() => route.path === '/login');
const activeMenuKey = computed(() => route.path);

const sseTagType = computed(() => {
  if (realtime.status.value === 'connected') return 'success';
  if (realtime.status.value === 'connecting') return 'warning';
  return 'error';
});

const sseLabel = computed(() => {
  if (realtime.status.value === 'connected') return 'SSE 实时通道已连接';
  if (realtime.status.value === 'connecting') return 'SSE 重连中...';
  return 'SSE 已断开';
});

watch(
  () => authStore.token,
  async (tok) => {
    if (tok) {
      await authStore.loadProfile();
      realtime.connect(tok);
      void nodesStore.refreshAll();
      void tasksStore.refreshTasks();
    } else {
      realtime.disconnect();
    }
  },
  { immediate: true }
);

function handleMenuSelect(key: string) {
  if (key !== route.path) {
    void router.push(key);
  }
}

function handleLogout() {
  realtime.disconnect();
  authStore.logout();
  void router.push('/login');
}
</script>

<template>
  <NConfigProvider
    :theme="darkTheme"
    :theme-overrides="themeOverrides"
    :locale="zhCN"
    :date-locale="dateZhCN"
  >
    <NMessageProvider>
      <NDialogProvider>
        <template v-if="isLoginPage">
          <RouterView />
        </template>

        <NLayout v-else has-sider style="min-height: 100vh">
          <NLayoutSider
            bordered
            collapse-mode="width"
            :collapsed-width="64"
            :width="224"
            show-trigger="bar"
          >
            <div class="brand-header">
              <div class="brand-logo">
                <NIcon :size="20" color="#38bdf8"><PulseOutline /></NIcon>
              </div>
              <div class="brand-text">
                <div class="brand-name">Server Center</div>
                <div class="brand-sub">Distributed Ops</div>
              </div>
            </div>

            <NMenu :value="activeMenuKey" :options="menuOptions" @update:value="handleMenuSelect" />
          </NLayoutSider>

          <NLayout>
            <NLayoutHeader bordered class="top-header">
              <div class="header-left">
                <NTag :type="sseTagType" size="small" round :bordered="false">
                  {{ sseLabel }}
                </NTag>
                <span class="header-stat tabular-nums">
                  在线节点 {{ nodesStore.summary?.nodes.online ?? 0 }} /
                  {{ nodesStore.summary?.nodes.total ?? 0 }}
                </span>
              </div>

              <NSpace align="center" :size="12">
                <NBadge
                  :value="tasksStore.activeCount"
                  :max="99"
                  :show="tasksStore.activeCount > 0"
                >
                  <NButton size="small" secondary @click="tasksStore.drawerOpen = true">
                    <template #icon>
                      <NIcon><ListOutline /></NIcon>
                    </template>
                    异步任务中心
                  </NButton>
                </NBadge>

                <NTag v-if="authStore.user?.role" size="small" :bordered="false" type="info">
                  {{ authStore.user.role }}
                </NTag>
                <span class="user-badge">{{
                  authStore.user?.display_name || authStore.user?.username || 'admin'
                }}</span>
                <NButton size="small" quaternary @click="handleLogout">
                  <template #icon>
                    <NIcon><LogOutOutline /></NIcon>
                  </template>
                  退出
                </NButton>
              </NSpace>
            </NLayoutHeader>

            <NLayoutContent content-style="padding: 20px 24px;">
              <RouterView />
            </NLayoutContent>
          </NLayout>
        </NLayout>

        <AsyncTaskDrawer />
      </NDialogProvider>
    </NMessageProvider>
  </NConfigProvider>
</template>

<style scoped>
.brand-header {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 16px 16px 14px;
  border-bottom: 1px solid #1f2937;
}

.brand-logo {
  width: 34px;
  height: 34px;
  border-radius: 8px;
  background: rgba(56, 189, 248, 0.14);
  display: grid;
  place-items: center;
  flex-shrink: 0;
}

.brand-name {
  font-weight: 700;
  font-size: 15px;
  color: #f8fafc;
  line-height: 1.2;
}

.brand-sub {
  font-size: 11px;
  color: #64748b;
  letter-spacing: 0.04em;
}

.top-header {
  height: 54px;
  padding: 0 24px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.header-left {
  display: flex;
  align-items: center;
  gap: 14px;
}

.header-stat {
  font-size: 13px;
  color: #94a3b8;
}

.user-badge {
  font-size: 13px;
  color: #cbd5e1;
  padding: 2px 8px;
  border-radius: 6px;
  background: rgba(148, 163, 184, 0.12);
}
</style>
