package model

import (
	"encoding/json"
	"time"

	"server-center/pkg/alert"
	"server-center/pkg/queuedriver"
)

// Standard node status constants.
const (
	NodeStatusOnline    = "ONLINE"
	NodeStatusOffline   = "OFFLINE"
	NodeStatusUpgrading = "UPGRADING"
	NodeStatusDraining  = "DRAINING"
)

// Standard async task and command item status constants.
const (
	TaskStatusPending       = "PENDING"
	TaskStatusRunning       = "RUNNING"
	TaskStatusSucceeded     = "SUCCEEDED"
	TaskStatusPartialFailed = "PARTIAL_FAILED"
	TaskStatusFailed        = "FAILED"
	TaskStatusTimeout       = "TIMEOUT"
)

// NodeOSInfo stores static hardware and OS metadata serialized into nodes.os_info_json.
type NodeOSInfo struct {
	OS              string `json:"os"`
	Platform        string `json:"platform"`
	PlatformVersion string `json:"platform_version"`
	KernelVersion   string `json:"kernel_version"`
	Arch            string `json:"arch"`
	CPUCores        int32  `json:"cpu_cores"`
	MemTotalBytes   uint64 `json:"mem_total_bytes"`
	DiskTotalBytes  uint64 `json:"disk_total_bytes"`
}

// NodeMetricsSnapshot stores the latest telemetry snapshot serialized into nodes.metrics_json.
type NodeMetricsSnapshot struct {
	CollectedAtMs int64   `json:"collected_at_ms"`
	CPUUsagePct   float64 `json:"cpu_usage_pct"`
	MemUsagePct   float64 `json:"mem_usage_pct"`
	MemUsedBytes  uint64  `json:"mem_used_bytes"`
	DiskUsagePct  float64 `json:"disk_usage_pct"`
	DiskUsedBytes uint64  `json:"disk_used_bytes"`
	Load1         float64 `json:"load1"`
	Load5         float64 `json:"load5"`
	Load15        float64 `json:"load15"`
	NetRxBytesSec uint64  `json:"net_rx_bytes_sec"`
	NetTxBytesSec uint64  `json:"net_tx_bytes_sec"`
	AgentRSSBytes uint64  `json:"agent_rss_bytes"`
	RunningProcs  int32   `json:"running_procs"`
	AgentUptime   int64   `json:"agent_uptime_sec"`
}

// Node represents a managed server or container host (table: nodes).
type Node struct {
	ID              string    `gorm:"type:varchar(64);primaryKey" json:"id"`
	Name            string    `gorm:"type:varchar(128);not null;index" json:"name"`
	Hostname        string    `gorm:"type:varchar(128);not null" json:"hostname"`
	PrimaryIP       string    `gorm:"type:varchar(64);not null;index" json:"primary_ip"`
	IPAddrsJSON     string    `gorm:"type:text;not null" json:"-"`
	LabelsJSON      string    `gorm:"type:text;not null" json:"-"`
	OSInfoJSON      string    `gorm:"type:text;not null" json:"-"`
	DriversJSON     string    `gorm:"type:text;not null" json:"-"`
	AgentVersion    string    `gorm:"type:varchar(32);not null;index" json:"agent_version"`
	SecretHash      string    `gorm:"type:varchar(128);not null" json:"-"`
	Status          string    `gorm:"type:varchar(24);not null;index" json:"status"`
	MetricsJSON     string    `gorm:"type:text" json:"-"`
	CronVersion     uint64    `gorm:"default:0" json:"cron_version"`
	LastHeartbeatAt int64     `gorm:"not null;index" json:"last_heartbeat_at"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`

	// Decoded convenience views for API JSON responses (not persisted directly).
	IPAddrs []string             `gorm:"-" json:"ip_addrs"`
	Labels  map[string]string    `gorm:"-" json:"labels"`
	OSInfo  NodeOSInfo           `gorm:"-" json:"os_info"`
	Drivers []string             `gorm:"-" json:"drivers"`
	Metrics *NodeMetricsSnapshot `gorm:"-" json:"metrics,omitempty"`
}

// Hydrate decodes JSON columns into structured API fields.
func (n *Node) Hydrate() {
	n.IPAddrs = []string{}
	if n.IPAddrsJSON != "" {
		_ = json.Unmarshal([]byte(n.IPAddrsJSON), &n.IPAddrs)
	}
	n.Labels = map[string]string{}
	if n.LabelsJSON != "" {
		_ = json.Unmarshal([]byte(n.LabelsJSON), &n.Labels)
	}
	if n.OSInfoJSON != "" {
		_ = json.Unmarshal([]byte(n.OSInfoJSON), &n.OSInfo)
	}
	n.Drivers = []string{}
	if n.DriversJSON != "" {
		_ = json.Unmarshal([]byte(n.DriversJSON), &n.Drivers)
	}
	if n.MetricsJSON != "" {
		var m NodeMetricsSnapshot
		if err := json.Unmarshal([]byte(n.MetricsJSON), &m); err == nil {
			n.Metrics = &m
		}
	}
}

// BootstrapToken stores one-time or reusable onboarding tokens (table: bootstrap_tokens).
type BootstrapToken struct {
	ID                uint64     `gorm:"primaryKey;autoIncrement" json:"id"`
	Name              string     `gorm:"type:varchar(128);not null" json:"name"`
	TokenHash         string     `gorm:"type:varchar(128);uniqueIndex;not null" json:"-"`
	TokenPreview      string     `gorm:"type:varchar(32);not null" json:"token_preview"`
	DefaultLabelsJSON string     `gorm:"type:text;not null" json:"-"`
	MaxUses           int        `gorm:"default:0" json:"max_uses"` // 0 = unlimited
	UsedCount         int        `gorm:"default:0" json:"used_count"`
	ExpiresAt         *time.Time `json:"expires_at,omitempty"`
	Revoked           bool       `gorm:"default:false;index" json:"revoked"`
	CreatedBy         string     `gorm:"type:varchar(64);not null" json:"created_by"`
	CreatedAt         time.Time  `json:"created_at"`

	DefaultLabels map[string]string `gorm:"-" json:"default_labels"`
}

// Hydrate decodes DefaultLabelsJSON.
func (t *BootstrapToken) Hydrate() {
	t.DefaultLabels = map[string]string{}
	if t.DefaultLabelsJSON != "" {
		_ = json.Unmarshal([]byte(t.DefaultLabelsJSON), &t.DefaultLabels)
	}
}

// ProcessConfig stores versioned managed daemon configuration files (table: process_configs).
type ProcessConfig struct {
	ID                 uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name               string    `gorm:"type:varchar(128);not null;index" json:"name"`
	Driver             string    `gorm:"type:varchar(32);not null" json:"driver"`
	TargetSelectorJSON string    `gorm:"type:text;not null" json:"target_selector_json"`
	FileName           string    `gorm:"type:varchar(128);not null" json:"file_name"`
	Content            string    `gorm:"type:text;not null" json:"content"`
	Version            int       `gorm:"not null;default:1" json:"version"`
	UpdatedBy          string    `gorm:"type:varchar(64);not null" json:"updated_by"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// NodeProcess mirrors real-time managed daemon state reported by each Agent (table: node_processes).
type NodeProcess struct {
	ID            uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	NodeID        string    `gorm:"type:varchar(64);not null;uniqueIndex:idx_node_proc_uniq;index" json:"node_id"`
	Driver        string    `gorm:"type:varchar(32);not null;uniqueIndex:idx_node_proc_uniq" json:"driver"`
	Name          string    `gorm:"type:varchar(128);not null;uniqueIndex:idx_node_proc_uniq" json:"name"`
	GroupName     string    `gorm:"type:varchar(128);not null;index" json:"group_name"`
	State         string    `gorm:"type:varchar(24);not null;index" json:"state"`
	PID           int32     `gorm:"default:0" json:"pid"`
	UptimeSec     int64     `gorm:"default:0" json:"uptime_sec"`
	CPUPercent    float64   `gorm:"default:0" json:"cpu_percent"`
	RSSBytes      uint64    `gorm:"default:0" json:"rss_bytes"`
	StdoutLogfile string    `gorm:"type:varchar(512)" json:"stdout_logfile"`
	StderrLogfile string    `gorm:"type:varchar(512)" json:"stderr_logfile"`
	Description   string    `gorm:"type:varchar(255)" json:"description"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// AsyncTask tracks a parent asynchronous control operation across one or more nodes (table: async_tasks).
type AsyncTask struct {
	TaskID       string          `gorm:"type:varchar(64);primaryKey" json:"task_id"`
	Action       string          `gorm:"type:varchar(64);not null;index" json:"action"`
	Title        string          `gorm:"type:varchar(255);not null" json:"title"`
	OperatorID   string          `gorm:"type:varchar(64);not null" json:"operator_id"`
	TotalCount   int             `gorm:"not null;default:0" json:"total_count"`
	SuccessCount int             `gorm:"not null;default:0" json:"success_count"`
	FailedCount  int             `gorm:"not null;default:0" json:"failed_count"`
	Status       string          `gorm:"type:varchar(24);not null;index" json:"status"`
	CreatedAt    time.Time       `json:"created_at"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
	Items        []AsyncTaskItem `gorm:"-" json:"items,omitempty"`
}

// AsyncTaskItem tracks a single per-node command execution keyed by idempotent command_id (table: async_task_items).
type AsyncTaskItem struct {
	CommandID  string     `gorm:"type:varchar(64);primaryKey" json:"command_id"`
	TaskID     string     `gorm:"type:varchar(64);not null;index" json:"task_id"`
	NodeID     string     `gorm:"type:varchar(64);not null;index" json:"node_id"`
	TargetName string     `gorm:"type:varchar(255);not null" json:"target_name"`
	Status     string     `gorm:"type:varchar(24);not null;index" json:"status"`
	ExitCode   int32      `gorm:"default:0" json:"exit_code"`
	Message    string     `gorm:"type:varchar(512)" json:"message"`
	OutputText string     `gorm:"type:text" json:"output_text"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// User represents a console operator account (table: users).
type User struct {
	ID               uint64     `gorm:"primaryKey;autoIncrement" json:"id"`
	Username         string     `gorm:"type:varchar(64);uniqueIndex;not null" json:"username"`
	DisplayName      string     `gorm:"type:varchar(128);not null" json:"display_name"`
	Email            string     `gorm:"type:varchar(128)" json:"email"`
	PasswordHash     string     `gorm:"type:varchar(128);not null" json:"-"`
	Role             string     `gorm:"type:varchar(32);not null;default:viewer" json:"role"`
	AuthProvider     string     `gorm:"type:varchar(32);not null;default:local" json:"auth_provider"`
	OIDCSubject      string     `gorm:"column:oidc_subject;type:varchar(128);index" json:"oidc_subject,omitempty"`
	NodeSelectorJSON string     `gorm:"type:text" json:"-"`
	Status           string     `gorm:"type:varchar(24);not null;default:ACTIVE" json:"status"`
	LastLoginAt      *time.Time `json:"last_login_at,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`

	NodeSelector map[string]string `gorm:"-" json:"node_selector"`
}

// Hydrate decodes User.NodeSelectorJSON into NodeSelector.
func (u *User) Hydrate() {
	u.NodeSelector = map[string]string{}
	if u.NodeSelectorJSON != "" {
		_ = json.Unmarshal([]byte(u.NodeSelectorJSON), &u.NodeSelector)
	}
}

// PrepareJSON encodes User.NodeSelector into NodeSelectorJSON.
func (u *User) PrepareJSON() {
	if u.NodeSelector == nil {
		u.NodeSelector = map[string]string{}
	}
	u.NodeSelectorJSON = MarshalJSONString(u.NodeSelector, "{}")
}

// Role defines an RBAC role with function permission codes and a node Label Selector scope (table: roles).
type Role struct {
	ID               uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name             string    `gorm:"type:varchar(64);uniqueIndex;not null" json:"name"`
	DisplayName      string    `gorm:"type:varchar(128);not null" json:"display_name"`
	Description      string    `gorm:"type:varchar(255)" json:"description"`
	PermissionsJSON  string    `gorm:"type:text;not null" json:"-"`
	NodeSelectorJSON string    `gorm:"type:text;not null" json:"-"`
	IsBuiltin        bool      `gorm:"default:false" json:"is_builtin"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`

	Permissions  []string          `gorm:"-" json:"permissions"`
	NodeSelector map[string]string `gorm:"-" json:"node_selector"`
}

// Hydrate decodes PermissionsJSON and NodeSelectorJSON into structured API views.
func (r *Role) Hydrate() {
	r.Permissions = []string{}
	if r.PermissionsJSON != "" {
		_ = json.Unmarshal([]byte(r.PermissionsJSON), &r.Permissions)
	}
	r.NodeSelector = map[string]string{}
	if r.NodeSelectorJSON != "" {
		_ = json.Unmarshal([]byte(r.NodeSelectorJSON), &r.NodeSelector)
	}
}

// PrepareJSON encodes Permissions and NodeSelector into persistence columns.
func (r *Role) PrepareJSON() {
	if r.Permissions == nil {
		r.Permissions = []string{}
	}
	r.PermissionsJSON = MarshalJSONString(r.Permissions, "[]")
	if r.NodeSelector == nil {
		r.NodeSelector = map[string]string{}
	}
	r.NodeSelectorJSON = MarshalJSONString(r.NodeSelector, "{}")
}

// Audit result status constants.
const (
	AuditResultInitiated = "INITIATED"
	AuditResultSucceeded = "SUCCEEDED"
	AuditResultFailed    = "FAILED"
	AuditResultDenied    = "DENIED"
)

// AuditLog is an append-only immutable security audit trail record (table: audit_logs).
type AuditLog struct {
	ID            uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	TraceID       string    `gorm:"type:varchar(64);not null;index" json:"trace_id"`
	OperatorID    uint64    `gorm:"not null;index" json:"operator_id"`
	OperatorName  string    `gorm:"type:varchar(64);not null;index" json:"operator_name"`
	SourceIP      string    `gorm:"type:varchar(64);not null" json:"source_ip"`
	UserAgent     string    `gorm:"type:varchar(255);default:''" json:"user_agent"`
	Module        string    `gorm:"type:varchar(32);not null;index" json:"module"`
	Action        string    `gorm:"type:varchar(64);not null;index" json:"action"`
	TargetSummary string    `gorm:"type:varchar(255);not null" json:"target_summary"`
	BeforeJSON    string    `gorm:"type:text" json:"before_json"`
	AfterJSON     string    `gorm:"type:text" json:"after_json"`
	DiffText      string    `gorm:"type:text" json:"diff_text"`
	ResultStatus  string    `gorm:"type:varchar(24);not null;index" json:"result_status"`
	CreatedAt     time.Time `gorm:"not null;index" json:"created_at"`
}

// Standard cron route strategy, job type & concurrency policy constants.
const (
	CronJobTypeShell = "SHELL"
	CronJobTypeHTTP  = "HTTP"

	CronRouteSpecified = "SPECIFIED"
	CronRouteRandom    = "RANDOM"
	CronRouteBroadcast = "BROADCAST"

	CronConcurrencySkip     = "SKIP"
	CronConcurrencyParallel = "PARALLEL"
	CronConcurrencyReplace  = "REPLACE"

	CronPickLeastLoad = "least_load"
	CronPickRandom    = "random"
)

// SystemMeta stores small durable global counters/flags (e.g. monotonic cron_version).
type SystemMeta struct {
	Key       string    `gorm:"type:varchar(64);primaryKey" json:"key"`
	Value     string    `gorm:"type:varchar(255);not null" json:"value"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CronNodeSelector defines target node matching rules for distributed Cron jobs.
type CronNodeSelector struct {
	NodeIDs      []string          `json:"node_ids,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	PickStrategy string            `json:"pick_strategy,omitempty"` // least_load (default) / random
}

// CronJob defines a distributed scheduled job (table: cron_jobs).
type CronJob struct {
	ID                uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name              string    `gorm:"type:varchar(128);not null;index" json:"name"`
	GroupName         string    `gorm:"type:varchar(64);not null;index;default:default" json:"group_name"`
	CronExpr          string    `gorm:"type:varchar(64);not null" json:"cron_expr"`
	JobType           string    `gorm:"type:varchar(16);not null;default:SHELL" json:"job_type"` // SHELL | HTTP
	Command           string    `gorm:"type:text;not null" json:"command"`                       // shell command or HTTP URL
	HTTPMethod        string    `gorm:"type:varchar(16);default:''" json:"http_method"`          // GET | POST | PUT | DELETE | HEAD
	HTTPHeadersJSON   string    `gorm:"type:text" json:"-"`
	HTTPBody          string    `gorm:"type:text" json:"http_body"`
	WorkDir           string    `gorm:"type:varchar(255);default:''" json:"work_dir"`
	RunAsUser         string    `gorm:"type:varchar(64);default:''" json:"run_as_user"`
	EnvJSON           string    `gorm:"type:text" json:"-"`
	RouteStrategy     string    `gorm:"type:varchar(24);not null;default:SPECIFIED" json:"route_strategy"`
	NodeSelectorJSON  string    `gorm:"type:text;not null" json:"-"`
	ConcurrencyPolicy string    `gorm:"type:varchar(24);not null;default:SKIP" json:"concurrency_policy"`
	TimeoutSec        int32     `gorm:"default:300" json:"timeout_sec"`
	MaxRetries        int32     `gorm:"default:0" json:"max_retries"`
	RetryIntervalSec  int32     `gorm:"default:10" json:"retry_interval_sec"`
	Enabled           bool      `gorm:"default:true;index" json:"enabled"`
	Version           uint64    `gorm:"not null;default:1" json:"version"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`

	// Decoded JSON views for API responses and routing logic.
	Env          map[string]string `gorm:"-" json:"env"`
	HTTPHeaders  map[string]string `gorm:"-" json:"http_headers"`
	NodeSelector CronNodeSelector  `gorm:"-" json:"node_selector"`
}

// Hydrate decodes EnvJSON, HTTPHeadersJSON, and NodeSelectorJSON into structured fields.
func (j *CronJob) Hydrate() {
	if j.JobType == "" {
		j.JobType = CronJobTypeShell
	}
	j.Env = map[string]string{}
	if j.EnvJSON != "" {
		_ = json.Unmarshal([]byte(j.EnvJSON), &j.Env)
	}
	j.HTTPHeaders = map[string]string{}
	if j.HTTPHeadersJSON != "" {
		_ = json.Unmarshal([]byte(j.HTTPHeadersJSON), &j.HTTPHeaders)
	}
	j.NodeSelector = CronNodeSelector{}
	if j.NodeSelectorJSON != "" {
		_ = json.Unmarshal([]byte(j.NodeSelectorJSON), &j.NodeSelector)
	}
	if j.NodeSelector.NodeIDs == nil {
		j.NodeSelector.NodeIDs = []string{}
	}
	if j.NodeSelector.Labels == nil {
		j.NodeSelector.Labels = map[string]string{}
	}
}

// PrepareJSON encodes Env, HTTPHeaders, and NodeSelector into their JSON persistence columns.
func (j *CronJob) PrepareJSON() {
	if j.JobType == "" {
		j.JobType = CronJobTypeShell
	}
	if j.Env == nil {
		j.Env = map[string]string{}
	}
	if j.HTTPHeaders == nil {
		j.HTTPHeaders = map[string]string{}
	}
	j.EnvJSON = MarshalJSONString(j.Env, "{}")
	j.HTTPHeadersJSON = MarshalJSONString(j.HTTPHeaders, "{}")
	j.NodeSelectorJSON = MarshalJSONString(j.NodeSelector, "{}")
}

// CronJobRun archives cron execution reports with idempotent run_uuid deduplication (table: cron_job_runs).
type CronJobRun struct {
	ID          uint64 `gorm:"primaryKey;autoIncrement" json:"id"`
	RunUUID     string `gorm:"type:varchar(64);uniqueIndex;not null" json:"run_uuid"`
	JobID       uint64 `gorm:"not null;index" json:"job_id"`
	NodeID      string `gorm:"type:varchar(64);not null;index" json:"node_id"`
	TriggerType string `gorm:"type:varchar(24);not null" json:"trigger_type"`
	Status      string `gorm:"type:varchar(24);not null;index" json:"status"`
	ExitCode    int32  `gorm:"default:0" json:"exit_code"`
	StartedAtMs int64  `gorm:"not null;index" json:"started_at_ms"`
	EndedAtMs   int64  `gorm:"default:0" json:"ended_at_ms"`
	DurationMs  int64  `gorm:"default:0" json:"duration_ms"`
	OutputTail  string `gorm:"type:text" json:"output_tail"`
	ErrorMsg    string `gorm:"type:varchar(512)" json:"error_msg"`
}

// Alert rule target types & event status constants.
const (
	AlertTargetNodeOffline  = "NODE_OFFLINE"
	AlertTargetNodeHighLoad = "NODE_HIGH_LOAD"
	AlertTargetProcFatal    = "PROC_FATAL"
	AlertTargetCronFailed   = "CRON_FAILED"
	AlertTargetQueueBacklog = "QUEUE_BACKLOG"

	AlertStatusFiring   = "FIRING"
	AlertStatusResolved = "RESOLVED"
	AlertStatusSilenced = "SILENCED"
)

// AlertChannel represents an encrypted notification channel (table: alert_channels).
type AlertChannel struct {
	ID                  uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name                string    `gorm:"type:varchar(128);not null;index" json:"name"`
	Type                string    `gorm:"type:varchar(24);not null;index" json:"type"` // feishu / wecom / dingtalk / webhook / email
	EncryptedConfigJSON string    `gorm:"type:text;not null" json:"-"`
	TemplateBody        string    `gorm:"type:text" json:"template_body"`
	Enabled             bool      `gorm:"default:true;index" json:"enabled"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`

	// Masked config populated for API responses (never contains plaintext secrets).
	Config *alert.ChannelConfig `gorm:"-" json:"config,omitempty"`
}

// AlertCondition configures threshold, sustained duration, and scope filters for an AlertRule.
type AlertCondition struct {
	Metric         string            `json:"metric,omitempty"`          // load1 (default) / cpu_pct / mem_pct / disk_pct
	Threshold      float64           `json:"threshold,omitempty"`       // numeric threshold for high load or queue backlog
	DurationSec    int               `json:"duration_sec,omitempty"`    // sustained seconds before firing (0 = immediate)
	NodeLabels     map[string]string `json:"node_labels,omitempty"`     // optional node label filter
	NodeIDs        []string          `json:"node_ids,omitempty"`        // optional node ID filter
	ProcessPattern string            `json:"process_pattern,omitempty"` // optional substring match on process name
	JobIDs         []uint64          `json:"job_ids,omitempty"`         // optional cron job IDs
	IncludeTimeout *bool             `json:"include_timeout,omitempty"` // CRON_FAILED: include TIMEOUT (default true)
	QueuePattern   string            `json:"queue_pattern,omitempty"`   // optional queue name substring filter
	Severity       string            `json:"severity,omitempty"`        // WARN / CRITICAL
}

// AlertMuteWindow defines a recurring or one-off maintenance silence period.
type AlertMuteWindow struct {
	Name      string `json:"name,omitempty"`
	Days      []int  `json:"days,omitempty"`       // 0=Sunday .. 6=Saturday (empty = all days)
	StartTime string `json:"start_time,omitempty"` // "HH:MM" (supports overnight e.g. "23:00"-"06:00")
	EndTime   string `json:"end_time,omitempty"`   // "HH:MM"
	StartAt   string `json:"start_at,omitempty"`   // optional RFC3339 one-off window start
	EndAt     string `json:"end_at,omitempty"`     // optional RFC3339 one-off window end
	Timezone  string `json:"timezone,omitempty"`   // optional IANA timezone (default Local)
}

// AlertRule defines a monitoring alert rule with convergence cooldown and mute windows (table: alert_rules).
type AlertRule struct {
	ID              uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name            string    `gorm:"type:varchar(128);not null;index" json:"name"`
	TargetType      string    `gorm:"type:varchar(32);not null;index" json:"target_type"`
	ConditionJSON   string    `gorm:"type:text;not null" json:"-"`
	CooldownSec     int       `gorm:"default:600" json:"cooldown_sec"`
	MuteWindowsJSON string    `gorm:"type:text;not null" json:"-"`
	ChannelIDsJSON  string    `gorm:"type:text;not null" json:"-"`
	Enabled         bool      `gorm:"default:true;index" json:"enabled"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`

	Condition   AlertCondition    `gorm:"-" json:"condition"`
	MuteWindows []AlertMuteWindow `gorm:"-" json:"mute_windows"`
	ChannelIDs  []uint64          `gorm:"-" json:"channel_ids"`
}

// Hydrate decodes JSON columns into structured views.
func (r *AlertRule) Hydrate() {
	r.Condition = AlertCondition{}
	if r.ConditionJSON != "" {
		_ = json.Unmarshal([]byte(r.ConditionJSON), &r.Condition)
	}
	if r.Condition.NodeLabels == nil {
		r.Condition.NodeLabels = map[string]string{}
	}
	if r.Condition.NodeIDs == nil {
		r.Condition.NodeIDs = []string{}
	}
	if r.Condition.JobIDs == nil {
		r.Condition.JobIDs = []uint64{}
	}
	r.MuteWindows = []AlertMuteWindow{}
	if r.MuteWindowsJSON != "" {
		_ = json.Unmarshal([]byte(r.MuteWindowsJSON), &r.MuteWindows)
	}
	r.ChannelIDs = []uint64{}
	if r.ChannelIDsJSON != "" {
		_ = json.Unmarshal([]byte(r.ChannelIDsJSON), &r.ChannelIDs)
	}
}

// PrepareJSON serializes Condition, MuteWindows, and ChannelIDs into persistence columns.
func (r *AlertRule) PrepareJSON() {
	r.ConditionJSON = MarshalJSONString(r.Condition, "{}")
	if r.MuteWindows == nil {
		r.MuteWindows = []AlertMuteWindow{}
	}
	r.MuteWindowsJSON = MarshalJSONString(r.MuteWindows, "[]")
	if r.ChannelIDs == nil {
		r.ChannelIDs = []uint64{}
	}
	r.ChannelIDsJSON = MarshalJSONString(r.ChannelIDs, "[]")
}

// AlertEvent archives fired, silenced, and resolved alert occurrences (table: alert_events).
type AlertEvent struct {
	ID          uint64     `gorm:"primaryKey;autoIncrement" json:"id"`
	RuleID      uint64     `gorm:"not null;index" json:"rule_id"`
	RuleName    string     `gorm:"type:varchar(128);not null" json:"rule_name"`
	TargetType  string     `gorm:"type:varchar(32);not null;index" json:"target_type"`
	Fingerprint string     `gorm:"type:varchar(191);not null;index" json:"fingerprint"`
	Severity    string     `gorm:"type:varchar(16);not null" json:"severity"`
	Status      string     `gorm:"type:varchar(24);not null;index" json:"status"` // FIRING / RESOLVED / SILENCED
	Summary     string     `gorm:"type:varchar(512);not null" json:"summary"`
	DetailJSON  string     `gorm:"type:text" json:"-"`
	FiredAt     time.Time  `gorm:"not null;index" json:"fired_at"`
	ResolvedAt  *time.Time `json:"resolved_at,omitempty"`

	Details map[string]any `gorm:"-" json:"details,omitempty"`
}

// Hydrate decodes DetailJSON into Details.
func (e *AlertEvent) Hydrate() {
	e.Details = map[string]any{}
	if e.DetailJSON != "" {
		_ = json.Unmarshal([]byte(e.DetailJSON), &e.Details)
	}
}

// Queue connection status & layout constants.
const (
	QueueDriverRedis = "redis"

	QueueConnStatusActive   = "ACTIVE"
	QueueConnStatusError    = "ERROR"
	QueueConnStatusDisabled = "DISABLED"
)

// QueueConnectionOptions holds structured connection fields, TLS options, and optional SSH bastion tunnel settings.
// Persisted encrypted via AES-256-GCM in QueueConnection.EncryptedOptionsJSON; secrets are masked as "******" in API responses.
type QueueConnectionOptions struct {
	Host                  string                `json:"host,omitempty"`
	Port                  int                   `json:"port,omitempty"`
	Username              string                `json:"username,omitempty"`
	Password              string                `json:"password,omitempty"`
	TLSInsecureSkipVerify bool                  `json:"tls_insecure_skip_verify,omitempty"`
	SSH                   queuedriver.SSHConfig `json:"ssh"`
}

// QueueConnection stores an encrypted broker connection managed centrally by Center (table: queue_connections).
type QueueConnection struct {
	ID                   uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name                 string    `gorm:"type:varchar(128);uniqueIndex;not null" json:"name"`
	Driver               string    `gorm:"type:varchar(32);not null;index" json:"driver"`               // redis / rabbitmq / kafka
	EncryptedDSN         string    `gorm:"column:encrypted_dsn;type:text;not null" json:"-"`            // AES-256-GCM encrypted DSN
	EncryptedOptionsJSON string    `gorm:"column:encrypted_options_json;type:text;default:''" json:"-"` // AES-256-GCM encrypted structured options + SSH tunnel
	DBIndex              int       `gorm:"column:db_index;default:0" json:"db_index"`
	TLSEnabled           bool      `gorm:"column:tls_enabled;default:false" json:"tls_enabled"`
	KeyPrefix            string    `gorm:"type:varchar(128);default:''" json:"key_prefix"`
	DefaultDecodersJSON  string    `gorm:"type:text;not null" json:"-"`
	Status               string    `gorm:"type:varchar(24);not null;default:'ACTIVE';index" json:"status"`
	LastError            string    `gorm:"type:varchar(512);default:''" json:"last_error,omitempty"`
	CreatedAt            time.Time `json:"created_at"`
	UpdatedAt            time.Time `json:"updated_at"`

	MaskedDSN       string                  `gorm:"-" json:"masked_dsn,omitempty"`
	Options         *QueueConnectionOptions `gorm:"-" json:"options,omitempty"`
	DefaultDecoders []string                `gorm:"-" json:"default_decoders"`
	Pipelines       []QueuePipeline         `gorm:"-" json:"pipelines,omitempty"`
}

// Hydrate decodes DefaultDecodersJSON into DefaultDecoders.
func (c *QueueConnection) Hydrate() {
	c.DefaultDecoders = []string{}
	if c.DefaultDecodersJSON != "" {
		_ = json.Unmarshal([]byte(c.DefaultDecodersJSON), &c.DefaultDecoders)
	}
	if len(c.DefaultDecoders) == 0 {
		c.DefaultDecoders = []string{"json_pretty"}
	}
	for i := range c.Pipelines {
		c.Pipelines[i].Hydrate()
	}
}

// PrepareJSON serializes DefaultDecoders into DefaultDecodersJSON.
func (c *QueueConnection) PrepareJSON() {
	if len(c.DefaultDecoders) == 0 {
		c.DefaultDecoders = []string{"json_pretty"}
	}
	c.DefaultDecodersJSON = MarshalJSONString(c.DefaultDecoders, `["json_pretty"]`)
}

// QueuePipeline configures per-queue key layout and PayloadDecoder chain (table: queue_pipelines).
type QueuePipeline struct {
	ID               uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	ConnectionID     uint64    `gorm:"not null;index" json:"connection_id"`
	QueuePattern     string    `gorm:"type:varchar(191);not null" json:"queue_pattern"`
	QueueLayout      string    `gorm:"type:varchar(32);not null;default:'plain_list'" json:"queue_layout"`
	DLQName          string    `gorm:"column:dlq_name;type:varchar(191);default:''" json:"dlq_name"`
	DelayedZSetName  string    `gorm:"column:delayed_zset_name;type:varchar(191);default:''" json:"delayed_zset_name"`
	DecoderChainJSON string    `gorm:"type:text;not null" json:"-"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`

	DecoderChain []string `gorm:"-" json:"decoder_chain"`
}

// Hydrate decodes DecoderChainJSON into DecoderChain.
func (p *QueuePipeline) Hydrate() {
	p.DecoderChain = []string{}
	if p.DecoderChainJSON != "" {
		_ = json.Unmarshal([]byte(p.DecoderChainJSON), &p.DecoderChain)
	}
}

// PrepareJSON serializes DecoderChain into DecoderChainJSON.
func (p *QueuePipeline) PrepareJSON() {
	if p.DecoderChain == nil {
		p.DecoderChain = []string{}
	}
	p.DecoderChainJSON = MarshalJSONString(p.DecoderChain, "[]")
}

// AgentRelease stores an uploaded multi-arch Agent upgrade binary and its SHA-256 digest (table: agent_releases).
type AgentRelease struct {
	ID               uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Version          string    `gorm:"type:varchar(64);not null;index" json:"version"`
	OS               string    `gorm:"column:os;type:varchar(24);not null;index" json:"os"`     // linux / windows
	Arch             string    `gorm:"column:arch;type:varchar(24);not null;index" json:"arch"` // amd64 / arm64
	FileName         string    `gorm:"type:varchar(255);not null" json:"file_name"`
	FilePath         string    `gorm:"type:varchar(512);not null" json:"-"`
	SizeBytes        int64     `gorm:"not null" json:"size_bytes"`
	SHA256Hex        string    `gorm:"column:sha256_hex;type:varchar(64);not null;index" json:"sha256_hex"`
	ReleaseNotes     string    `gorm:"type:text" json:"release_notes"`
	GraySelectorJSON string    `gorm:"type:text" json:"-"`
	UploadedBy       string    `gorm:"type:varchar(64);not null" json:"uploaded_by"`
	CreatedAt        time.Time `json:"created_at"`

	GraySelector map[string]string `gorm:"-" json:"gray_selector"`
}

// Hydrate decodes GraySelectorJSON into GraySelector.
func (r *AgentRelease) Hydrate() {
	r.GraySelector = map[string]string{}
	if r.GraySelectorJSON != "" {
		_ = json.Unmarshal([]byte(r.GraySelectorJSON), &r.GraySelector)
	}
}

// PrepareJSON serializes GraySelector into GraySelectorJSON.
func (r *AgentRelease) PrepareJSON() {
	if r.GraySelector == nil {
		r.GraySelector = map[string]string{}
	}
	r.GraySelectorJSON = MarshalJSONString(r.GraySelector, "{}")
}

// MarshalJSONString encodes v as compact JSON string (returning fallback on error).
func MarshalJSONString(v any, fallback string) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return fallback
	}
	return string(raw)
}
