import { createRouter, createWebHistory } from 'vue-router';
import { TOKEN_STORAGE_KEY } from '@/api/client';

const router = createRouter({
  history: createWebHistory(),
  routes: [
    {
      path: '/login',
      name: 'login',
      component: () => import('@/views/LoginView.vue'),
      meta: { public: true },
    },
    {
      path: '/',
      redirect: '/dashboard',
    },
    {
      path: '/dashboard',
      name: 'dashboard',
      component: () => import('@/views/DashboardView.vue'),
      meta: { title: '资产监控大盘' },
    },
    {
      path: '/nodes',
      name: 'nodes',
      component: () => import('@/views/NodesView.vue'),
      meta: { title: '节点资产与接入' },
    },
    {
      path: '/processes',
      name: 'processes',
      component: () => import('@/views/ProcessesView.vue'),
      meta: { title: 'Supervisor 进程管控' },
    },
    {
      path: '/cron-jobs',
      name: 'cron-jobs',
      component: () => import('@/views/CronJobsView.vue'),
      meta: { title: '分布式定时任务' },
    },
    {
      path: '/queues',
      name: 'queues',
      component: () => import('@/views/QueuesView.vue'),
      meta: { title: '异构队列中心' },
    },
    {
      path: '/alerts',
      name: 'alerts',
      component: () => import('@/views/AlertsView.vue'),
      meta: { title: '模板化告警中心' },
    },
    {
      path: '/releases',
      name: 'releases',
      component: () => import('@/views/ReleasesView.vue'),
      meta: { title: '灰度版本发布' },
    },
    {
      path: '/audit-rbac',
      name: 'audit-rbac',
      component: () => import('@/views/AuditRbacView.vue'),
      meta: { title: '安全审计与 RBAC' },
    },
  ],
});

router.beforeEach((to) => {
  const hasToken = Boolean(localStorage.getItem(TOKEN_STORAGE_KEY));
  if (!to.meta.public && !hasToken) {
    return { path: '/login', query: { redirect: to.fullPath } };
  }
  if (to.path === '/login' && hasToken) {
    return { path: '/dashboard' };
  }
  return true;
});

export default router;
