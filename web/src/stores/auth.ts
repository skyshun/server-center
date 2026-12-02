import { computed, ref } from 'vue';
import { defineStore } from 'pinia';
import { apiLogin, apiMe, TOKEN_STORAGE_KEY, type User } from '@/api/client';

export const useAuthStore = defineStore('auth', () => {
  const token = ref<string>(localStorage.getItem(TOKEN_STORAGE_KEY) || '');
  const user = ref<User | null>(null);
  const permissions = ref<string[]>([]);
  const nodeSelector = ref<Record<string, string>>({});
  const isAuthenticated = computed(() => Boolean(token.value));

  function hasPermission(perm: string): boolean {
    if (!perm) return true;
    if (user.value?.role === 'super_admin') return true;
    if (permissions.value.includes('*') || permissions.value.includes(perm)) return true;
    return permissions.value.some((p) => p.endsWith(':*') && perm.startsWith(p.slice(0, -1)));
  }

  async function login(username: string, password: string) {
    const res = await apiLogin(username, password);
    token.value = res.token;
    user.value = res.user;
    localStorage.setItem(TOKEN_STORAGE_KEY, res.token);
    await loadProfile();
  }

  async function loadProfile() {
    if (!token.value) return;
    try {
      const profile = await apiMe();
      user.value = profile.user;
      permissions.value = profile.permissions ?? [];
      nodeSelector.value = profile.node_selector ?? {};
    } catch {
      logout();
    }
  }

  async function loginWithToken(newToken: string) {
    token.value = newToken;
    localStorage.setItem(TOKEN_STORAGE_KEY, newToken);
    await loadProfile();
  }

  function logout() {
    token.value = '';
    user.value = null;
    permissions.value = [];
    nodeSelector.value = {};
    localStorage.removeItem(TOKEN_STORAGE_KEY);
  }

  return {
    token,
    user,
    permissions,
    nodeSelector,
    isAuthenticated,
    hasPermission,
    login,
    loginWithToken,
    loadProfile,
    logout,
  };
});
