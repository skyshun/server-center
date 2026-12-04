import axios from 'axios';

export interface User {
  id: number;
  username: string;
  display_name: string;
  email?: string;
  role: string;
  auth_provider: string;
  status: string;
  node_selector?: Record<string, string>;
  last_login_at?: string;
  created_at?: string;
  updated_at?: string;
}

export interface ProfileResponse {
  user: User;
  permissions?: string[];
  node_selector?: Record<string, string>;
}

export interface NodeOSInfo {
  os: string;
  platform: string;
  platform_version: string;
  kernel_version: string;
  arch: string;
  cpu_cores: number;
  mem_total_bytes: number;
  disk_total_bytes: number;
}

export interface NodeMetrics {
  collected_at_ms: number;
  cpu_usage_pct: number;
  mem_usage_pct: number;
  mem_used_bytes: number;
  disk_usage_pct: number;
  disk_used_bytes: number;
  load1: number;
  load5: number;
  load15: number;
  net_rx_bytes_sec: number;
  net_tx_bytes_sec: number;
  agent_rss_bytes: number;
  running_procs: number;
  agent_uptime_sec: number;
}

export interface NodeItem {
  id: string;
  name: string;
  hostname: string;
  primary_ip: string;
  ip_addrs: string[];
  labels: Record<string, string>;
  os_info: NodeOSInfo;
  drivers: string[];
  agent_version: string;
  status: 'ONLINE' | 'OFFLINE' | 'UPGRADING' | 'DRAINING' | string;
  metrics?: NodeMetrics;
  cron_version: number;
  last_heartbeat_at: number;
  created_at: string;
  updated_at: string;
}

export interface NodeProcess {
  id: number;
  node_id: string;
  driver: string;
  name: string;
  group_name: string;
  state: string;
  pid: number;
  uptime_sec: number;
  cpu_percent: number;
  rss_bytes: number;
  stdout_logfile: string;
  stderr_logfile: string;
  description: string;
  updated_at: string;
}

export interface AsyncTaskItem {
  command_id: string;
  task_id: string;
  node_id: string;
  target_name: string;
  status: string;
  exit_code: number;
  message: string;
  output_text: string;
  started_at?: string;
  finished_at?: string;
}

export interface AsyncTask {
  task_id: string;
  action: string;
  title: string;
  operator_id: string;
  total_count: number;
  success_count: number;
  failed_count: number;
  status: string;
  created_at: string;
  finished_at?: string;
  items?: AsyncTaskItem[];
}

export interface BootstrapTokenItem {
  id: number;
  name: string;
  token_preview: string;
  default_labels: Record<string, string>;
  max_uses: number;
  used_count: number;
  expires_at?: string;
  revoked: boolean;
  created_by: string;
  created_at: string;
}

export interface ProcessConfigItem {
  id: number;
  name: string;
  driver: string;
  target_selector_json: string;
  file_name: string;
  content: string;
  version: number;
  updated_by: string;
  updated_at: string;
}

export interface DashboardSummary {
  nodes: { total: number; online: number; offline: number };
  processes: { total: number; running: number; fatal: number; stopped: number };
  cluster_metrics: { avg_cpu_pct: number; avg_mem_pct: number; avg_disk_pct: number };
  active_log_streams: number;
  recent_tasks: AsyncTask[];
  center_version: string;
}

export const TOKEN_STORAGE_KEY = 'sc_auth_token';

export const http = axios.create({
  baseURL: '/api/v1',
  timeout: 15000,
});

http.interceptors.request.use((config) => {
  const token = localStorage.getItem(TOKEN_STORAGE_KEY);
  if (token) {
    config.headers.Authorization = `Bearer ${token}`;
  }
  return config;
});

http.interceptors.response.use(
  (resp) => resp,
  (err) => {
    if (err?.response?.status === 401 && !window.location.pathname.startsWith('/login')) {
      localStorage.removeItem(TOKEN_STORAGE_KEY);
      window.location.href = '/login';
    }
    return Promise.reject(err);
  }
);

export async function apiLogin(username: string, password: string) {
  const { data } = await http.post<{ token: string; expires_at: number; user: User }>(
    '/auth/login',
    {
      username,
      password,
    }
  );
  return data;
}

export async function apiMe() {
  const { data } = await http.get<ProfileResponse>('/auth/me');
  return data;
}

export async function apiDashboardSummary() {
  const { data } = await http.get<DashboardSummary>('/dashboard/summary');
  return data;
}

export async function apiListNodes(params?: { status?: string; q?: string }) {
  const { data } = await http.get<{ items: NodeItem[]; total: number }>('/nodes', { params });
  return data.items;
}

export async function apiUpdateNode(
  id: string,
  payload: { name?: string; labels?: Record<string, string> }
) {
  const { data } = await http.put<{ node: NodeItem }>(`/nodes/${encodeURIComponent(id)}`, payload);
  return data.node;
}

export async function apiDeleteNode(id: string) {
  await http.delete(`/nodes/${encodeURIComponent(id)}`);
}

export async function apiListBootstrapTokens() {
  const { data } = await http.get<{
    items: BootstrapTokenItem[];
    grpc_addr: string;
    base_url: string;
  }>('/bootstrap-tokens');
  return data;
}

export async function apiCreateBootstrapToken(payload: {
  name: string;
  default_labels?: Record<string, string>;
  max_uses?: number;
  ttl_hours?: number;
}) {
  const { data } = await http.post<{ token: BootstrapTokenItem; plain_token: string }>(
    '/bootstrap-tokens',
    payload
  );
  return data;
}

export async function apiRevokeBootstrapToken(id: number) {
  await http.delete(`/bootstrap-tokens/${id}`);
}

export async function apiListProcesses(params?: {
  node_id?: string;
  driver?: string;
  state?: string;
  q?: string;
}) {
  const { data } = await http.get<{ items: NodeProcess[]; total: number }>('/processes', {
    params,
  });
  return data.items;
}

export async function apiProcessAction(payload: {
  node_ids: string[];
  driver?: string;
  program_name?: string;
  action: 'start' | 'stop' | 'restart' | 'reload' | 'list';
  timeout_sec?: number;
}) {
  const { data } = await http.post<{ task: AsyncTask }>('/processes/action', payload);
  return data.task;
}

export async function apiDeployProcessConfig(payload: {
  node_ids: string[];
  name?: string;
  driver?: string;
  file_name: string;
  content: string;
}) {
  const { data } = await http.post<{ config: ProcessConfigItem; task: AsyncTask }>(
    '/processes/config',
    payload
  );
  return data;
}

export async function apiListProcessConfigs() {
  const { data } = await http.get<{ items: ProcessConfigItem[] }>('/processes/configs');
  return data.items;
}

export async function apiRedeployProcessConfig(id: number, nodeIds?: string[]) {
  const { data } = await http.post<{ config: ProcessConfigItem; task: AsyncTask }>(
    `/processes/configs/${id}/deploy`,
    { node_ids: nodeIds }
  );
  return data;
}

export async function apiDeleteProcessConfig(
  id: number,
  payload?: { apply_remote?: boolean; node_ids?: string[] }
) {
  const { data } = await http.delete<{ deleted: boolean; task?: AsyncTask }>(
    `/processes/configs/${id}`,
    { data: payload }
  );
  return data;
}

export async function apiListTasks(limit = 50) {
  const { data } = await http.get<{ items: AsyncTask[] }>('/tasks', { params: { limit } });
  return data.items;
}

export async function apiGetTask(taskId: string) {
  const { data } = await http.get<{ task: AsyncTask }>(`/tasks/${encodeURIComponent(taskId)}`);
  return data.task;
}

// --- Phase 2: Distributed Cron Jobs & Runs ---

export interface CronNodeSelector {
  node_ids?: string[];
  labels?: Record<string, string>;
  pick_strategy?: 'least_load' | 'random' | string;
}

export interface CronJobItem {
  id: number;
  name: string;
  group_name: string;
  cron_expr: string;
  job_type: 'SHELL' | 'HTTP' | string;
  command: string;
  http_method: string;
  http_headers: Record<string, string>;
  http_body: string;
  work_dir: string;
  run_as_user: string;
  env: Record<string, string>;
  route_strategy: 'SPECIFIED' | 'RANDOM' | 'BROADCAST' | string;
  node_selector: CronNodeSelector;
  concurrency_policy: 'SKIP' | 'PARALLEL' | 'REPLACE' | string;
  timeout_sec: number;
  max_retries: number;
  retry_interval_sec: number;
  enabled: boolean;
  version: number;
  created_at: string;
  updated_at: string;
}

export interface CronJobPayload {
  name: string;
  group_name?: string;
  cron_expr: string;
  job_type?: 'SHELL' | 'HTTP' | string;
  command: string;
  http_method?: string;
  http_headers?: Record<string, string>;
  http_body?: string;
  work_dir?: string;
  run_as_user?: string;
  env?: Record<string, string>;
  route_strategy: string;
  node_selector: CronNodeSelector;
  concurrency_policy: string;
  timeout_sec?: number;
  max_retries?: number;
  retry_interval_sec?: number;
  enabled?: boolean;
}

export interface CronJobRunItem {
  id: number;
  run_uuid: string;
  job_id: number;
  node_id: string;
  trigger_type: string;
  status: string;
  exit_code: number;
  started_at_ms: number;
  ended_at_ms: number;
  duration_ms: number;
  output_tail: string;
  error_msg: string;
}

export interface CronTriggerResult {
  task: AsyncTask;
  runs: Array<{ node_id: string; run_uuid: string }>;
}

export async function apiListCronJobs(params?: {
  group?: string;
  route_strategy?: string;
  enabled?: boolean;
  q?: string;
}) {
  const { data } = await http.get<{ items: CronJobItem[]; total: number; global_version: number }>(
    '/cron-jobs',
    {
      params,
    }
  );
  return data;
}

export async function apiCreateCronJob(payload: CronJobPayload) {
  const { data } = await http.post<{ job: CronJobItem; global_version: number }>(
    '/cron-jobs',
    payload
  );
  return data;
}

export async function apiUpdateCronJob(id: number, payload: CronJobPayload) {
  const { data } = await http.put<{ job: CronJobItem; global_version: number }>(
    `/cron-jobs/${id}`,
    payload
  );
  return data;
}

export async function apiToggleCronJob(id: number, enabled: boolean) {
  const { data } = await http.patch<{ job: CronJobItem; global_version: number }>(
    `/cron-jobs/${id}/toggle`,
    {
      enabled,
    }
  );
  return data;
}

export async function apiDeleteCronJob(id: number) {
  const { data } = await http.delete<{ deleted: boolean; global_version: number }>(
    `/cron-jobs/${id}`
  );
  return data;
}

export async function apiTriggerCronJob(id: number, nodeIds?: string[]) {
  const { data } = await http.post<CronTriggerResult>(
    `/cron-jobs/${id}/trigger`,
    nodeIds && nodeIds.length > 0 ? { node_ids: nodeIds } : {}
  );
  return data;
}

export async function apiKillCronJob(
  id: number,
  payload?: { run_uuid?: string; node_id?: string }
) {
  const { data } = await http.post<{ task: AsyncTask }>(`/cron-jobs/${id}/kill`, payload ?? {});
  return data.task;
}

export async function apiListCronRuns(params?: {
  job_id?: number;
  node_id?: string;
  status?: string;
  trigger_type?: string;
  limit?: number;
  offset?: number;
}) {
  const { data } = await http.get<{ items: CronJobRunItem[]; total: number }>('/cron-runs', {
    params,
  });
  return data;
}

export async function apiGetCronRun(runUuid: string) {
  const { data } = await http.get<{ run: CronJobRunItem }>(
    `/cron-runs/${encodeURIComponent(runUuid)}`
  );
  return data.run;
}

export async function apiKillCronRun(runUuid: string, nodeId?: string) {
  const { data } = await http.post<{ task: AsyncTask }>(
    `/cron-runs/${encodeURIComponent(runUuid)}/kill`,
    nodeId ? { node_id: nodeId } : {}
  );
  return data.task;
}

// --- Phase 2: Alerts (Channels, Rules & Events) ---

export interface AlertChannelConfig {
  webhook_url?: string;
  secret?: string;
  headers?: Record<string, string>;
  method?: string;
  smtp_host?: string;
  smtp_port?: number;
  smtp_username?: string;
  smtp_password?: string;
  from?: string;
  to?: string[];
  use_tls?: boolean;
}

export interface AlertChannelItem {
  id: number;
  name: string;
  type: 'feishu' | 'wecom' | 'dingtalk' | 'webhook' | 'email' | string;
  config?: AlertChannelConfig;
  template_body: string;
  enabled: boolean;
  created_at: string;
  updated_at: string;
}

export interface AlertCondition {
  metric?: string;
  threshold?: number;
  duration_sec?: number;
  node_labels?: Record<string, string>;
  node_ids?: string[];
  process_pattern?: string;
  job_ids?: number[];
  include_timeout?: boolean;
  queue_pattern?: string;
  severity?: 'INFO' | 'WARN' | 'CRITICAL' | string;
}

export interface AlertMuteWindow {
  name?: string;
  days?: number[];
  start_time?: string;
  end_time?: string;
  start_at?: string;
  end_at?: string;
  timezone?: string;
}

export interface AlertRuleItem {
  id: number;
  name: string;
  target_type:
    'NODE_OFFLINE' | 'NODE_HIGH_LOAD' | 'PROC_FATAL' | 'CRON_FAILED' | 'QUEUE_BACKLOG' | string;
  condition: AlertCondition;
  cooldown_sec: number;
  mute_windows: AlertMuteWindow[];
  channel_ids: number[];
  enabled: boolean;
  created_at: string;
  updated_at: string;
}

export interface AlertEventItem {
  id: number;
  rule_id: number;
  rule_name: string;
  target_type: string;
  fingerprint: string;
  severity: string;
  status: 'FIRING' | 'RESOLVED' | 'SILENCED' | string;
  summary: string;
  details?: Record<string, unknown>;
  fired_at: string;
  resolved_at?: string;
}

export async function apiListAlertChannels() {
  const { data } = await http.get<{ items: AlertChannelItem[]; total: number }>('/alert-channels');
  return data.items;
}

export async function apiCreateAlertChannel(payload: {
  name: string;
  type: string;
  config: AlertChannelConfig;
  template_body?: string;
  enabled?: boolean;
}) {
  const { data } = await http.post<{ channel: AlertChannelItem }>('/alert-channels', payload);
  return data.channel;
}

export async function apiUpdateAlertChannel(
  id: number,
  payload: {
    name: string;
    type: string;
    config: AlertChannelConfig;
    template_body?: string;
    enabled?: boolean;
  }
) {
  const { data } = await http.put<{ channel: AlertChannelItem }>(`/alert-channels/${id}`, payload);
  return data.channel;
}

export async function apiDeleteAlertChannel(id: number) {
  await http.delete(`/alert-channels/${id}`);
}

export async function apiTestAlertChannel(id: number) {
  const { data } = await http.post<{ ok: boolean; message?: string; error?: string }>(
    `/alert-channels/${id}/test`
  );
  return data;
}

export async function apiListAlertRules(targetType?: string) {
  const { data } = await http.get<{ items: AlertRuleItem[]; total: number }>('/alert-rules', {
    params: targetType ? { target_type: targetType } : undefined,
  });
  return data.items;
}

export async function apiCreateAlertRule(payload: {
  name: string;
  target_type: string;
  condition: AlertCondition;
  cooldown_sec: number;
  mute_windows?: AlertMuteWindow[];
  channel_ids: number[];
  enabled?: boolean;
}) {
  const { data } = await http.post<{ rule: AlertRuleItem }>('/alert-rules', payload);
  return data.rule;
}

export async function apiUpdateAlertRule(
  id: number,
  payload: {
    name: string;
    target_type: string;
    condition: AlertCondition;
    cooldown_sec: number;
    mute_windows?: AlertMuteWindow[];
    channel_ids: number[];
    enabled?: boolean;
  }
) {
  const { data } = await http.put<{ rule: AlertRuleItem }>(`/alert-rules/${id}`, payload);
  return data.rule;
}

export async function apiToggleAlertRule(id: number, enabled: boolean) {
  const { data } = await http.patch<{ rule: AlertRuleItem }>(`/alert-rules/${id}/toggle`, {
    enabled,
  });
  return data.rule;
}

export async function apiDeleteAlertRule(id: number) {
  await http.delete(`/alert-rules/${id}`);
}

export async function apiListAlertEvents(params?: {
  rule_id?: number;
  status?: string;
  severity?: string;
  target_type?: string;
  fingerprint?: string;
  limit?: number;
  offset?: number;
}) {
  const { data } = await http.get<{ items: AlertEventItem[]; total: number }>('/alert-events', {
    params,
  });
  return data;
}

export async function apiResolveAlertEvent(id: number) {
  const { data } = await http.post<{ event: AlertEventItem }>(`/alert-events/${id}/resolve`);
  return data.event;
}

// --- Phase 2: RBAC & Append-Only Diff Audit ---

export interface PermissionMeta {
  code: string;
  module: string;
  description: string;
}

export interface RoleItem {
  id: number;
  name: string;
  display_name: string;
  description: string;
  permissions: string[];
  node_selector: Record<string, string>;
  is_builtin: boolean;
  created_at: string;
  updated_at: string;
}

export interface AuditLogItem {
  id: number;
  trace_id: string;
  operator_id: number;
  operator_name: string;
  source_ip: string;
  user_agent: string;
  module: string;
  action: string;
  target_summary: string;
  before_json: string;
  after_json: string;
  diff_text: string;
  result_status: 'INITIATED' | 'SUCCEEDED' | 'FAILED' | 'DENIED' | string;
  created_at: string;
}

export async function apiListPermissions() {
  const { data } = await http.get<{ items: PermissionMeta[] }>('/rbac/permissions');
  return data.items;
}

export async function apiListRoles() {
  const { data } = await http.get<{ items: RoleItem[]; total: number }>('/rbac/roles');
  return data.items;
}

export async function apiCreateRole(payload: {
  name: string;
  display_name?: string;
  description?: string;
  permissions: string[];
  node_selector?: Record<string, string>;
}) {
  const { data } = await http.post<{ role: RoleItem }>('/rbac/roles', payload);
  return data.role;
}

export async function apiUpdateRole(
  id: number,
  payload: {
    display_name?: string;
    description?: string;
    permissions: string[];
    node_selector?: Record<string, string>;
  }
) {
  const { data } = await http.put<{ role: RoleItem }>(`/rbac/roles/${id}`, payload);
  return data.role;
}

export async function apiDeleteRole(id: number) {
  await http.delete(`/rbac/roles/${id}`);
}

export async function apiListUsers() {
  const { data } = await http.get<{ items: User[]; total: number }>('/rbac/users');
  return data.items;
}

export async function apiCreateUser(payload: {
  username: string;
  display_name?: string;
  email?: string;
  password: string;
  role: string;
  status?: string;
  node_selector?: Record<string, string>;
}) {
  const { data } = await http.post<{ user: User }>('/rbac/users', payload);
  return data.user;
}

export async function apiUpdateUser(
  id: number,
  payload: {
    display_name?: string;
    email?: string;
    password?: string;
    role?: string;
    status?: string;
    node_selector?: Record<string, string>;
  }
) {
  const { data } = await http.put<{ user: User }>(`/rbac/users/${id}`, payload);
  return data.user;
}

export async function apiDeleteUser(id: number) {
  await http.delete(`/rbac/users/${id}`);
}

export async function apiListAuditLogs(params?: {
  module?: string;
  action?: string;
  operator?: string;
  result_status?: string;
  q?: string;
  limit?: number;
  offset?: number;
}) {
  const { data } = await http.get<{ items: AuditLogItem[]; total: number }>('/audit-logs', {
    params,
  });
  return data;
}

export async function apiGetAuditLog(id: number) {
  const { data } = await http.get<{ audit_log: AuditLogItem }>(`/audit-logs/${id}`);
  return data.audit_log;
}

// --- Phase 3: OIDC SSO, Queue Center & Agent Releases ---

export interface OIDCConfigPublic {
  enabled: boolean;
  display_name?: string;
  login_url?: string;
}

export async function apiGetOIDCConfig() {
  const { data } = await http.get<OIDCConfigPublic>('/auth/oidc/config');
  return data;
}

export interface QueuePipeline {
  id: number;
  connection_id: number;
  queue_pattern: string;
  queue_layout: string;
  dlq_name: string;
  delayed_zset_name: string;
  decoder_chain: string[];
  created_at: string;
  updated_at: string;
}

export interface QueueSSHConfig {
  enabled: boolean;
  host?: string;
  port?: number;
  username?: string;
  auth_type?: 'password' | 'private_key';
  password?: string;
  private_key?: string;
  passphrase?: string;
}

export interface QueueConnectionOptions {
  host?: string;
  port?: number;
  username?: string;
  password?: string;
  tls_insecure_skip_verify?: boolean;
  ssh: QueueSSHConfig;
}

export interface QueueConnection {
  id: number;
  name: string;
  driver: string;
  masked_dsn?: string;
  options?: QueueConnectionOptions;
  db_index: number;
  tls_enabled: boolean;
  key_prefix: string;
  default_decoders: string[];
  status: string;
  last_error?: string;
  pipelines?: QueuePipeline[];
  created_at: string;
  updated_at: string;
}

export interface EnrichedQueueStats {
  queue_name: string;
  layout?: string;
  ready_count: number;
  delayed_count: number;
  reserved_count: number;
  dead_letter_count: number;
  consume_rate_sec: number;
  delayed_key?: string;
  reserved_key?: string;
  dead_letter_key?: string;
  connection_id: number;
  pipeline_id?: number;
  decoder_chain: string[];
  dlq_name?: string;
  delayed_zset_name?: string;
}

export interface DecodedView {
  decoder_chain: string[];
  content_type: 'application/json' | 'text/plain' | 'hex' | string;
  formatted: string;
  metadata?: Record<string, string>;
  lossless: boolean;
}

export interface DecodedQueueMessage {
  id: string;
  queue: string;
  score_or_eta?: number;
  attempts?: number;
  headers?: Record<string, string>;
  enqueued_at?: string;
  raw_size: number;
  raw_base64: string;
  decoded?: DecodedView;
  decode_error?: string;
}

export interface QueuePeekResponse {
  connection_id: number;
  queue_name: string;
  resolved_key: string;
  kind: 'ready' | 'delayed' | 'dlq';
  decoder_chain: string[];
  offset: number;
  limit: number;
  items: DecodedQueueMessage[];
}

export interface ReplayDLQResult {
  requested: number;
  replayed: number;
  skipped: number;
}

export async function apiListQueueDecoders() {
  const { data } = await http.get<{ items: string[] }>('/queues/decoders');
  return data.items;
}

export async function apiPreviewQueueDecode(payload: {
  payload?: string;
  payload_base64?: string;
  decoder_chain: string[];
}) {
  const { data } = await http.post<{ decoded: DecodedView }>('/queues/decode-preview', payload);
  return data.decoded;
}

export async function apiListQueueConnections() {
  const { data } = await http.get<{ items: QueueConnection[]; total: number }>(
    '/queues/connections'
  );
  return data.items;
}

export interface QueueConnectionSavePayload {
  id?: number;
  name?: string;
  driver?: string;
  dsn?: string;
  db_index?: number;
  tls_enabled?: boolean;
  key_prefix?: string;
  default_decoders?: string[];
  status?: string;
  options?: QueueConnectionOptions;
}

export async function apiTestQueueConnection(payload: QueueConnectionSavePayload) {
  const { data } = await http.post<{ ok: boolean; error?: string }>(
    '/queues/connections/test',
    payload
  );
  return data;
}

export async function apiCreateQueueConnection(payload: QueueConnectionSavePayload) {
  const { data } = await http.post<{ connection: QueueConnection }>('/queues/connections', payload);
  return data.connection;
}

export async function apiUpdateQueueConnection(id: number, payload: QueueConnectionSavePayload) {
  const { data } = await http.put<{ connection: QueueConnection }>(
    `/queues/connections/${id}`,
    payload
  );
  return data.connection;
}

export async function apiDeleteQueueConnection(id: number) {
  await http.delete(`/queues/connections/${id}`);
}

export async function apiPingQueueConnection(id: number) {
  const { data } = await http.post<{ ok: boolean; error?: string }>(
    `/queues/connections/${id}/ping`
  );
  return data;
}

export async function apiCreateQueuePipeline(
  connId: number,
  payload: {
    queue_pattern: string;
    queue_layout: string;
    dlq_name?: string;
    delayed_zset_name?: string;
    decoder_chain: string[];
  }
) {
  const { data } = await http.post<{ pipeline: QueuePipeline }>(
    `/queues/connections/${connId}/pipelines`,
    payload
  );
  return data.pipeline;
}

export async function apiUpdateQueuePipeline(
  id: number,
  payload: {
    queue_pattern: string;
    queue_layout: string;
    dlq_name?: string;
    delayed_zset_name?: string;
    decoder_chain: string[];
  }
) {
  const { data } = await http.put<{ pipeline: QueuePipeline }>(`/queues/pipelines/${id}`, payload);
  return data.pipeline;
}

export async function apiDeleteQueuePipeline(id: number) {
  await http.delete(`/queues/pipelines/${id}`);
}

export async function apiListQueueStats(connId: number, pattern?: string) {
  const { data } = await http.get<{ items: EnrichedQueueStats[]; total: number }>(
    `/queues/connections/${connId}/stats`,
    { params: pattern ? { pattern } : undefined }
  );
  return data.items;
}

export async function apiPeekQueueMessages(
  connId: number,
  params: {
    queue: string;
    kind: 'ready' | 'delayed' | 'dlq';
    offset?: number;
    limit?: number;
    decoders?: string[];
  }
) {
  const { data } = await http.get<QueuePeekResponse>(`/queues/connections/${connId}/messages`, {
    params: {
      queue: params.queue,
      kind: params.kind,
      offset: params.offset ?? 0,
      limit: params.limit ?? 20,
      decoders:
        params.decoders && params.decoders.length > 0 ? params.decoders.join(',') : undefined,
    },
  });
  return data;
}

export async function apiReplayQueueDLQ(
  connId: number,
  payload: { dlq: string; target_queue: string; msg_ids?: string[]; batch_limit?: number }
) {
  const { data } = await http.post<{ result: ReplayDLQResult }>(
    `/queues/connections/${connId}/dlq/replay`,
    payload
  );
  return data.result;
}

export async function apiDeleteQueueDLQ(
  connId: number,
  payload: { dlq: string; msg_ids: string[] }
) {
  const { data } = await http.post<{ deleted: number }>(
    `/queues/connections/${connId}/dlq/delete`,
    payload
  );
  return data.deleted;
}

export async function apiPurgeQueue(
  connId: number,
  payload: { queue_name: string; confirm_queue_name: string }
) {
  const { data } = await http.post<{ task: AsyncTask }>(
    `/queues/connections/${connId}/purge`,
    payload
  );
  return data.task;
}

export interface AgentReleaseItem {
  id: number;
  version: string;
  os: string;
  arch: string;
  file_name: string;
  size_bytes: number;
  sha256_hex: string;
  release_notes: string;
  gray_selector: Record<string, string>;
  uploaded_by: string;
  created_at: string;
}

export interface RolloutResponse {
  release: AgentReleaseItem;
  matched_nodes: string[];
  skipped_nodes?: string[];
  task: AsyncTask;
}

export async function apiListReleases(params?: { os?: string; arch?: string }) {
  const { data } = await http.get<{ items: AgentReleaseItem[]; total: number }>('/releases', {
    params,
  });
  return data.items;
}

export async function apiUploadRelease(formData: FormData) {
  const { data } = await http.post<{ release: AgentReleaseItem }>('/releases', formData, {
    headers: { 'Content-Type': 'multipart/form-data' },
    timeout: 5 * 60 * 1000,
  });
  return data.release;
}

export async function apiDeleteRelease(id: number) {
  await http.delete(`/releases/${id}`);
}

export async function apiRolloutRelease(
  id: number,
  payload: {
    node_ids?: string[];
    label_selector?: Record<string, string>;
    canary_count?: number;
  }
) {
  const { data } = await http.post<RolloutResponse>(`/releases/${id}/rollout`, payload);
  return data;
}
