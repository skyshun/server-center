<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import { NButton, NCard, NDivider, NForm, NFormItem, NIcon, NInput, useMessage } from 'naive-ui';
import { KeyOutline, PulseOutline } from '@vicons/ionicons5';
import { apiGetOIDCConfig, type OIDCConfigPublic } from '@/api/client';
import { useAuthStore } from '@/stores/auth';

const route = useRoute();
const router = useRouter();
const authStore = useAuthStore();
const message = useMessage();

const form = reactive({
  username: 'admin',
  password: '',
});
const submitting = ref(false);
const oidcConfig = ref<OIDCConfigPublic>({ enabled: false });

onMounted(async () => {
  // Handle OIDC callback redirect (?oidc_token=...&return_to=...)
  const oidcToken = typeof route.query.oidc_token === 'string' ? route.query.oidc_token.trim() : '';
  if (oidcToken) {
    submitting.value = true;
    try {
      await authStore.loginWithToken(oidcToken);
      if (authStore.isAuthenticated) {
        message.success('OIDC 单点登录成功');
        const returnTo =
          typeof route.query.return_to === 'string' && route.query.return_to.startsWith('/')
            ? route.query.return_to
            : '/dashboard';
        await router.replace(returnTo === '/' ? '/dashboard' : returnTo);
        return;
      }
      message.error('OIDC 会话校验失败，请重试');
    } finally {
      submitting.value = false;
    }
  }

  try {
    oidcConfig.value = await apiGetOIDCConfig();
  } catch {
    oidcConfig.value = { enabled: false };
  }
});

function handleOIDCLogin() {
  const redirect = typeof route.query.redirect === 'string' ? route.query.redirect : '/dashboard';
  const base = oidcConfig.value.login_url || '/api/v1/auth/oidc/login';
  window.location.href = `${base}?return_to=${encodeURIComponent(redirect)}`;
}

async function handleSubmit() {
  if (!form.username.trim() || !form.password) {
    message.warning('请输入用户名与密码');
    return;
  }
  submitting.value = true;
  try {
    await authStore.login(form.username.trim(), form.password);
    message.success('登录成功');
    const redirect = typeof route.query.redirect === 'string' ? route.query.redirect : '/dashboard';
    await router.push(redirect);
  } catch (err: unknown) {
    const errMsg =
      (err as { response?: { data?: { error?: string } } })?.response?.data?.error ||
      '认证失败，请检查账号或密码';
    message.error(errMsg);
  } finally {
    submitting.value = false;
  }
}
</script>

<template>
  <div class="login-page">
    <NCard class="login-card" :bordered="true">
      <div class="login-brand">
        <div class="login-icon">
          <NIcon :size="28" color="#38bdf8"><PulseOutline /></NIcon>
        </div>
        <h1>Server Center</h1>
        <p>轻量级企业级分布式运维控制中心</p>
      </div>

      <NForm @submit.prevent="handleSubmit">
        <NFormItem label="用户名">
          <NInput
            v-model:value="form.username"
            placeholder="请输入用户名（默认 admin）"
            autocomplete="username"
          />
        </NFormItem>
        <NFormItem label="密码">
          <NInput
            v-model:value="form.password"
            type="password"
            show-password-on="click"
            placeholder="请输入密码（默认 admin123）"
            autocomplete="current-password"
            @keyup.enter="handleSubmit"
          />
        </NFormItem>
        <NButton type="primary" block size="large" :loading="submitting" @click="handleSubmit">
          登录控制台
        </NButton>
      </NForm>

      <template v-if="oidcConfig.enabled">
        <NDivider style="margin: 18px 0 14px; font-size: 12px; color: #64748b"
          >或使用企业统一认证</NDivider
        >
        <NButton secondary type="info" block size="large" @click="handleOIDCLogin">
          <template #icon>
            <NIcon><KeyOutline /></NIcon>
          </template>
          {{ oidcConfig.display_name || '企业 SSO (OIDC)' }} 登录
        </NButton>
      </template>

      <div class="login-hint">本地默认初始化管理员：<code>admin</code> / <code>admin123</code></div>
    </NCard>
  </div>
</template>

<style scoped>
.login-page {
  min-height: 100vh;
  display: grid;
  place-items: center;
  padding: 24px;
  background:
    radial-gradient(circle at 20% 20%, rgba(56, 189, 248, 0.12), transparent 45%),
    radial-gradient(circle at 80% 80%, rgba(16, 185, 129, 0.08), transparent 45%), #0b1120;
}

.login-card {
  width: 100%;
  max-width: 400px;
  background: rgba(17, 24, 39, 0.92);
  border-radius: 12px;
}

.login-brand {
  text-align: center;
  margin-bottom: 24px;
}

.login-icon {
  width: 52px;
  height: 52px;
  border-radius: 14px;
  margin: 0 auto 12px;
  background: rgba(56, 189, 248, 0.14);
  display: grid;
  place-items: center;
}

.login-brand h1 {
  margin: 0;
  font-size: 22px;
  font-weight: 700;
}

.login-brand p {
  margin: 6px 0 0;
  font-size: 13px;
  color: #94a3b8;
}

.login-hint {
  margin-top: 16px;
  text-align: center;
  font-size: 12px;
  color: #64748b;
}

.login-hint code {
  color: #cbd5e1;
  background: #0f172a;
  padding: 2px 6px;
  border-radius: 4px;
}
</style>
