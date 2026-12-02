import { computed, ref } from 'vue';
import { defineStore } from 'pinia';
import { apiListTasks, type AsyncTask } from '@/api/client';

export const useTasksStore = defineStore('tasks', () => {
  const tasks = ref<AsyncTask[]>([]);
  const drawerOpen = ref(false);
  const loading = ref(false);

  const activeCount = computed(
    () => tasks.value.filter((t) => t.status === 'PENDING' || t.status === 'RUNNING').length
  );

  async function refreshTasks(limit = 50) {
    loading.value = true;
    try {
      tasks.value = await apiListTasks(limit);
    } finally {
      loading.value = false;
    }
  }

  function upsertTask(task: AsyncTask) {
    if (!task?.task_id) return;
    const idx = tasks.value.findIndex((t) => t.task_id === task.task_id);
    if (idx >= 0) {
      tasks.value[idx] = { ...tasks.value[idx], ...task };
    } else {
      tasks.value.unshift(task);
      if (tasks.value.length > 100) {
        tasks.value.length = 100;
      }
    }
  }

  function trackTask(task: AsyncTask, openDrawer = true) {
    upsertTask(task);
    if (openDrawer) {
      drawerOpen.value = true;
    }
  }

  return {
    tasks,
    drawerOpen,
    loading,
    activeCount,
    refreshTasks,
    upsertTask,
    trackTask,
  };
});
