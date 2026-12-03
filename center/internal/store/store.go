package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"

	"server-center/center/internal/auth"
	"server-center/center/internal/model"
	"server-center/pkg/crypto"
)

// ErrNotFound indicates the requested entity does not exist.
var ErrNotFound = errors.New("store: record not found")

// Store wraps GORM v2 for Center's relational state across SQLite / MySQL / PostgreSQL.
type Store struct {
	db     *gorm.DB
	driver string
}

// Open initializes the configured database driver, runs AutoMigrate, and returns Store.
func Open(driver, dsn string) (*Store, error) {
	driver = strings.ToLower(strings.TrimSpace(driver))
	if driver == "" {
		driver = "sqlite"
	}

	var dialector gorm.Dialector
	switch driver {
	case "sqlite", "sqlite3":
		if dsn == "" {
			dsn = "./data/center.db"
		}
		if dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
			if err := os.MkdirAll(filepath.Dir(dsn), 0o755); err != nil {
				return nil, fmt.Errorf("create sqlite data dir: %w", err)
			}
		}
		dialector = sqlite.Open(dsn)
	case "mysql":
		dialector = mysql.Open(dsn)
	case "postgres", "postgresql":
		dialector = postgres.Open(dsn)
	default:
		return nil, fmt.Errorf("unsupported database driver %q", driver)
	}

	db, err := gorm.Open(dialector, &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("open %s database: %w", driver, err)
	}

	if sqlDB, err := db.DB(); err == nil {
		if driver == "sqlite" || driver == "sqlite3" {
			// Serialize writes cleanly in SQLite and enable WAL + busy timeout.
			sqlDB.SetMaxOpenConns(1)
			_ = db.Exec("PRAGMA journal_mode=WAL;").Error
			_ = db.Exec("PRAGMA busy_timeout=5000;").Error
		} else {
			sqlDB.SetMaxOpenConns(32)
			sqlDB.SetMaxIdleConns(8)
			sqlDB.SetConnMaxLifetime(30 * time.Minute)
		}
	}

	if err := db.AutoMigrate(
		&model.SystemMeta{},
		&model.Node{},
		&model.BootstrapToken{},
		&model.ProcessConfig{},
		&model.NodeProcess{},
		&model.AsyncTask{},
		&model.AsyncTaskItem{},
		&model.User{},
		&model.Role{},
		&model.CronJob{},
		&model.CronJobRun{},
		&model.AlertChannel{},
		&model.AlertRule{},
		&model.AlertEvent{},
		&model.AuditLog{},
		&model.QueueConnection{},
		&model.QueuePipeline{},
		&model.AgentRelease{},
	); err != nil {
		return nil, fmt.Errorf("auto migrate schema: %w", err)
	}

	return &Store{db: db, driver: driver}, nil
}

// DB exposes the underlying *gorm.DB for advanced queries/migrations.
func (s *Store) DB() *gorm.DB {
	return s.db
}

// Close closes the underlying SQL connection pool.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

// SeedDefaults idempotently creates built-in RBAC roles, the default super_admin account, and initial bootstrap token.
func (s *Store) SeedDefaults(ctx context.Context, adminUser, adminPass, bootstrapToken string) error {
	builtinRoles := []model.Role{
		{
			Name:        "super_admin",
			DisplayName: "超级管理员",
			Description: "拥有全局所有节点、进程、定时任务、告警、队列、RBAC 与自升级权限",
			Permissions: []string{"*"},
			IsBuiltin:   true,
		},
		{
			Name:        "ops_engineer",
			DisplayName: "运维工程师",
			Description: "在授权节点标签作用域内执行进程启停、配置下发、Cron 编排与告警管理",
			Permissions: []string{
				"node:read", "node:write",
				"process:read", "process:operate", "process:config",
				"cron:read", "cron:write", "cron:operate",
				"alert:read", "alert:write",
				"queue:read", "queue:operate",
				"audit:read",
			},
			IsBuiltin: true,
		},
		{
			Name:        "viewer",
			DisplayName: "只读观察者",
			Description: "只读查看资产监控、实时日志与操作审计，禁止所有写操作",
			Permissions: []string{
				"node:read", "process:read", "cron:read", "alert:read", "queue:read", "audit:read",
			},
			IsBuiltin: true,
		},
	}
	for i := range builtinRoles {
		r := builtinRoles[i]
		var count int64
		if err := s.db.WithContext(ctx).Model(&model.Role{}).Where("name = ?", r.Name).Count(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			r.PrepareJSON()
			if err := s.db.WithContext(ctx).Create(&r).Error; err != nil {
				return err
			}
		}
	}

	// Only provision the initial super_admin when the users table is completely empty (first boot),
	// so renaming or removing the default admin in production never causes it to resurrect on restart.
	if strings.TrimSpace(adminUser) != "" && strings.TrimSpace(adminPass) != "" {
		var totalUsers int64
		if err := s.db.WithContext(ctx).Model(&model.User{}).Count(&totalUsers).Error; err != nil {
			return err
		}
		if totalUsers == 0 {
			hash, err := auth.HashPassword(adminPass)
			if err != nil {
				return err
			}
			u := &model.User{
				Username:     adminUser,
				DisplayName:  "Super Admin",
				PasswordHash: hash,
				Role:         "super_admin",
				AuthProvider: "local",
				Status:       "ACTIVE",
			}
			if err := s.db.WithContext(ctx).Create(u).Error; err != nil {
				return err
			}
		}
	}

	if strings.TrimSpace(bootstrapToken) != "" {
		hash := crypto.HashSecret(bootstrapToken)
		var count int64
		if err := s.db.WithContext(ctx).Model(&model.BootstrapToken{}).Where("token_hash = ?", hash).Count(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			preview := bootstrapToken
			if len(preview) > 10 {
				preview = preview[:6] + "..." + preview[len(preview)-4:]
			}
			tok := &model.BootstrapToken{
				Name:              "default-onboarding-token",
				TokenHash:         hash,
				TokenPreview:      preview,
				DefaultLabelsJSON: "{}",
				MaxUses:           0,
				CreatedBy:         "system",
			}
			if err := s.db.WithContext(ctx).Create(tok).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

// --- Users ---

func (s *Store) GetUserByUsername(ctx context.Context, username string) (*model.User, error) {
	var u model.User
	err := s.db.WithContext(ctx).Where("username = ?", username).First(&u).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err == nil {
		u.Hydrate()
	}
	return &u, err
}

func (s *Store) GetUserByID(ctx context.Context, id uint64) (*model.User, error) {
	var u model.User
	err := s.db.WithContext(ctx).First(&u, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err == nil {
		u.Hydrate()
	}
	return &u, err
}

func (s *Store) TouchUserLogin(ctx context.Context, id uint64) error {
	now := time.Now()
	return s.db.WithContext(ctx).Model(&model.User{}).Where("id = ?", id).Update("last_login_at", &now).Error
}

// --- Bootstrap Tokens ---

func (s *Store) CreateBootstrapToken(ctx context.Context, name, rawToken string, defaultLabels map[string]string, maxUses int, expiresAt *time.Time, createdBy string) (*model.BootstrapToken, error) {
	if defaultLabels == nil {
		defaultLabels = map[string]string{}
	}
	preview := rawToken
	if len(preview) > 10 {
		preview = preview[:6] + "..." + preview[len(preview)-4:]
	}
	tok := &model.BootstrapToken{
		Name:              name,
		TokenHash:         crypto.HashSecret(rawToken),
		TokenPreview:      preview,
		DefaultLabelsJSON: model.MarshalJSONString(defaultLabels, "{}"),
		MaxUses:           maxUses,
		ExpiresAt:         expiresAt,
		CreatedBy:         createdBy,
	}
	if err := s.db.WithContext(ctx).Create(tok).Error; err != nil {
		return nil, err
	}
	tok.Hydrate()
	return tok, nil
}

func (s *Store) ListBootstrapTokens(ctx context.Context) ([]model.BootstrapToken, error) {
	var list []model.BootstrapToken
	if err := s.db.WithContext(ctx).Order("id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	for i := range list {
		list[i].Hydrate()
	}
	return list, nil
}

func (s *Store) RevokeBootstrapToken(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Model(&model.BootstrapToken{}).Where("id = ?", id).Update("revoked", true)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

// ValidateAndConsumeBootstrapToken validates rawToken and atomically increments used_count.
func (s *Store) ValidateAndConsumeBootstrapToken(ctx context.Context, rawToken string) (*model.BootstrapToken, error) {
	rawToken = strings.TrimSpace(rawToken)
	if rawToken == "" {
		return nil, errors.New("bootstrap token is empty")
	}
	hash := crypto.HashSecret(rawToken)

	var matched model.BootstrapToken
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("token_hash = ?", hash).First(&matched).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return errors.New("invalid bootstrap token")
			}
			return err
		}
		if matched.Revoked {
			return errors.New("bootstrap token revoked")
		}
		if matched.ExpiresAt != nil && time.Now().After(*matched.ExpiresAt) {
			return errors.New("bootstrap token expired")
		}
		if matched.MaxUses > 0 && matched.UsedCount >= matched.MaxUses {
			return errors.New("bootstrap token usage limit exceeded")
		}
		if err := tx.Model(&matched).UpdateColumn("used_count", gorm.Expr("used_count + 1")).Error; err != nil {
			return err
		}
		matched.UsedCount++
		return nil
	})
	if err != nil {
		return nil, err
	}
	matched.Hydrate()
	return &matched, nil
}

// --- Nodes ---

func (s *Store) UpsertNode(ctx context.Context, node *model.Node) error {
	return s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"name", "hostname", "primary_ip", "ip_addrs_json", "labels_json",
			"os_info_json", "drivers_json", "agent_version", "secret_hash",
			"status", "cron_version", "last_heartbeat_at", "updated_at",
		}),
	}).Create(node).Error
}

func (s *Store) GetNode(ctx context.Context, nodeID string) (*model.Node, error) {
	var n model.Node
	err := s.db.WithContext(ctx).Where("id = ?", nodeID).First(&n).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	n.Hydrate()
	return &n, nil
}

func (s *Store) ListNodes(ctx context.Context, statusFilter, keyword string) ([]model.Node, error) {
	q := s.db.WithContext(ctx).Model(&model.Node{})
	if st := strings.TrimSpace(statusFilter); st != "" {
		q = q.Where("status = ?", strings.ToUpper(st))
	}
	if kw := strings.TrimSpace(keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("name LIKE ? OR hostname LIKE ? OR primary_ip LIKE ? OR labels_json LIKE ?", like, like, like, like)
	}
	var nodes []model.Node
	if err := q.Order("status DESC, name ASC").Find(&nodes).Error; err != nil {
		return nil, err
	}
	for i := range nodes {
		nodes[i].Hydrate()
	}
	return nodes, nil
}

func (s *Store) UpdateNodeMeta(ctx context.Context, nodeID, name string, labels map[string]string) (*model.Node, error) {
	updates := map[string]any{"updated_at": time.Now()}
	if strings.TrimSpace(name) != "" {
		updates["name"] = strings.TrimSpace(name)
	}
	if labels != nil {
		updates["labels_json"] = model.MarshalJSONString(labels, "{}")
	}
	res := s.db.WithContext(ctx).Model(&model.Node{}).Where("id = ?", nodeID).Updates(updates)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 0 {
		return nil, ErrNotFound
	}
	return s.GetNode(ctx, nodeID)
}

func (s *Store) DeleteNode(ctx context.Context, nodeID string) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("node_id = ?", nodeID).Delete(&model.NodeProcess{}).Error; err != nil {
			return err
		}
		res := tx.Where("id = ?", nodeID).Delete(&model.Node{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) UpdateNodeHeartbeat(ctx context.Context, nodeID string, tsMs int64, agentRSS uint64, load1 float64, runningProcs int32, uptimeSec int64, cronVersion uint64) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var n model.Node
		if err := tx.Select("id", "metrics_json").Where("id = ?", nodeID).First(&n).Error; err != nil {
			return err
		}
		var snap model.NodeMetricsSnapshot
		if n.MetricsJSON != "" {
			_ = json.Unmarshal([]byte(n.MetricsJSON), &snap)
		}
		snap.AgentRSSBytes = agentRSS
		snap.Load1 = load1
		snap.RunningProcs = runningProcs
		snap.AgentUptime = uptimeSec
		if snap.CollectedAtMs == 0 {
			snap.CollectedAtMs = tsMs
		}

		return tx.Model(&model.Node{}).Where("id = ?", nodeID).Updates(map[string]any{
			"status":            model.NodeStatusOnline,
			"last_heartbeat_at": tsMs,
			"cron_version":      cronVersion,
			"metrics_json":      model.MarshalJSONString(snap, "{}"),
			"updated_at":        time.Now(),
		}).Error
	})
}

func (s *Store) UpdateNodeMetrics(ctx context.Context, nodeID string, snap model.NodeMetricsSnapshot) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var n model.Node
		if err := tx.Select("id", "metrics_json").Where("id = ?", nodeID).First(&n).Error; err != nil {
			return err
		}
		// Preserve heartbeat-derived AgentRSS/AgentUptime if not set in metrics report.
		if n.MetricsJSON != "" {
			var prev model.NodeMetricsSnapshot
			if json.Unmarshal([]byte(n.MetricsJSON), &prev) == nil {
				if snap.AgentRSSBytes == 0 {
					snap.AgentRSSBytes = prev.AgentRSSBytes
				}
				if snap.AgentUptime == 0 {
					snap.AgentUptime = prev.AgentUptime
				}
			}
		}
		return tx.Model(&model.Node{}).Where("id = ?", nodeID).Updates(map[string]any{
			"metrics_json": model.MarshalJSONString(snap, "{}"),
			"updated_at":   time.Now(),
		}).Error
	})
}

func (s *Store) UpdateNodeCronVersion(ctx context.Context, nodeID string, version uint64) error {
	return s.db.WithContext(ctx).Model(&model.Node{}).Where("id = ?", nodeID).Update("cron_version", version).Error
}

// MarkStaleNodesOffline atomically transitions ONLINE nodes with last_heartbeat_at < cutoffMs to OFFLINE
// and returns the list of nodes that transitioned.
func (s *Store) MarkStaleNodesOffline(ctx context.Context, cutoffMs int64) ([]model.Node, error) {
	var stale []model.Node
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("status = ? AND last_heartbeat_at < ?", model.NodeStatusOnline, cutoffMs).Find(&stale).Error; err != nil {
			return err
		}
		if len(stale) == 0 {
			return nil
		}
		ids := make([]string, 0, len(stale))
		for i := range stale {
			ids = append(ids, stale[i].ID)
			stale[i].Status = model.NodeStatusOffline
			stale[i].Hydrate()
		}
		return tx.Model(&model.Node{}).Where("id IN ? AND status = ?", ids, model.NodeStatusOnline).Updates(map[string]any{
			"status":     model.NodeStatusOffline,
			"updated_at": time.Now(),
		}).Error
	})
	return stale, err
}

// --- Node Processes & Process Configs ---

func (s *Store) ReplaceNodeProcesses(ctx context.Context, nodeID string, procs []model.NodeProcess) error {
	now := time.Now()
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("node_id = ?", nodeID).Delete(&model.NodeProcess{}).Error; err != nil {
			return err
		}
		if len(procs) == 0 {
			return nil
		}
		for i := range procs {
			procs[i].ID = 0
			procs[i].NodeID = nodeID
			procs[i].UpdatedAt = now
		}
		return tx.Create(&procs).Error
	})
}

func (s *Store) ListNodeProcesses(ctx context.Context, nodeID, driver, state, keyword string) ([]model.NodeProcess, error) {
	q := s.db.WithContext(ctx).Model(&model.NodeProcess{})
	if v := strings.TrimSpace(nodeID); v != "" {
		q = q.Where("node_id = ?", v)
	}
	if v := strings.TrimSpace(driver); v != "" {
		q = q.Where("driver = ?", v)
	}
	if v := strings.TrimSpace(state); v != "" {
		q = q.Where("state = ?", strings.ToUpper(v))
	}
	if kw := strings.TrimSpace(keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("name LIKE ? OR group_name LIKE ? OR description LIKE ?", like, like, like)
	}
	var out []model.NodeProcess
	if err := q.Order("node_id ASC, group_name ASC, name ASC").Find(&out).Error; err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) SaveProcessConfig(ctx context.Context, cfg *model.ProcessConfig) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.ProcessConfig
		err := tx.Where("driver = ? AND file_name = ?", cfg.Driver, cfg.FileName).First(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			cfg.Version = 1
			cfg.UpdatedAt = time.Now()
			return tx.Create(cfg).Error
		}
		if err != nil {
			return err
		}
		cfg.ID = existing.ID
		cfg.Version = existing.Version + 1
		cfg.UpdatedAt = time.Now()
		return tx.Save(cfg).Error
	})
}

func (s *Store) GetProcessConfig(ctx context.Context, driver, fileName string) (*model.ProcessConfig, error) {
	var cfg model.ProcessConfig
	err := s.db.WithContext(ctx).Where("driver = ? AND file_name = ?", driver, fileName).First(&cfg).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (s *Store) ListProcessConfigs(ctx context.Context) ([]model.ProcessConfig, error) {
	var list []model.ProcessConfig
	err := s.db.WithContext(ctx).Order("updated_at DESC").Find(&list).Error
	return list, err
}

func (s *Store) GetProcessConfigByID(ctx context.Context, id uint64) (*model.ProcessConfig, error) {
	var cfg model.ProcessConfig
	err := s.db.WithContext(ctx).Where("id = ?", id).First(&cfg).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (s *Store) DeleteProcessConfig(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.ProcessConfig{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Async Tasks (with strict CAS state convergence) ---

func (s *Store) CreateAsyncTask(ctx context.Context, task *model.AsyncTask, items []model.AsyncTaskItem) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(task).Error; err != nil {
			return err
		}
		if len(items) > 0 {
			if err := tx.Create(&items).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) GetAsyncTask(ctx context.Context, taskID string) (*model.AsyncTask, error) {
	var task model.AsyncTask
	if err := s.db.WithContext(ctx).Where("task_id = ?", taskID).First(&task).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var items []model.AsyncTaskItem
	if err := s.db.WithContext(ctx).Where("task_id = ?", taskID).Order("node_id ASC, target_name ASC").Find(&items).Error; err != nil {
		return nil, err
	}
	task.Items = items
	return &task, nil
}

func (s *Store) ListAsyncTasks(ctx context.Context, limit int) ([]model.AsyncTask, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var tasks []model.AsyncTask
	if err := s.db.WithContext(ctx).Order("created_at DESC").Limit(limit).Find(&tasks).Error; err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return tasks, nil
	}
	ids := make([]string, 0, len(tasks))
	byID := make(map[string]int, len(tasks))
	for i, t := range tasks {
		ids = append(ids, t.TaskID)
		byID[t.TaskID] = i
	}
	var items []model.AsyncTaskItem
	if err := s.db.WithContext(ctx).Where("task_id IN ?", ids).Find(&items).Error; err != nil {
		return nil, err
	}
	for _, it := range items {
		if idx, ok := byID[it.TaskID]; ok {
			tasks[idx].Items = append(tasks[idx].Items, it)
		}
	}
	return tasks, nil
}

// UpdateTaskItemCAS applies an idempotent CAS state transition on async_task_items:
// WHERE command_id = ? AND status IN ('PENDING', 'RUNNING')
// preventing delayed/reordered packets from regressing terminal states.
// Returns the updated parent AsyncTask, updated item, and whether a state change actually occurred.
func (s *Store) UpdateTaskItemCAS(ctx context.Context, commandID, nextStatus string, exitCode int32, message, outputText string) (*model.AsyncTask, *model.AsyncTaskItem, bool, error) {
	var parent model.AsyncTask
	var item model.AsyncTaskItem
	var updated bool

	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("command_id = ?", commandID).First(&item).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNotFound
			}
			return err
		}

		// Prevent terminal regression or no-op RUNNING -> RUNNING overwrite.
		now := time.Now()
		updates := map[string]any{
			"status": nextStatus,
		}
		if nextStatus == model.TaskStatusRunning {
			if item.Status != model.TaskStatusPending {
				// Already RUNNING or terminal; do not overwrite.
				return loadParentTask(tx, item.TaskID, &parent)
			}
			updates["started_at"] = &now
			if message != "" {
				updates["message"] = message
			}
		} else {
			updates["exit_code"] = exitCode
			updates["message"] = message
			updates["output_text"] = outputText
			updates["finished_at"] = &now
			if item.StartedAt == nil {
				updates["started_at"] = &now
			}
		}

		res := tx.Model(&model.AsyncTaskItem{}).
			Where("command_id = ? AND status IN ?", commandID, []string{model.TaskStatusPending, model.TaskStatusRunning}).
			Updates(updates)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return loadParentTask(tx, item.TaskID, &parent)
		}
		updated = true

		if err := tx.Where("command_id = ?", commandID).First(&item).Error; err != nil {
			return err
		}

		// Recompute parent AsyncTask aggregate status & counts.
		var items []model.AsyncTaskItem
		if err := tx.Where("task_id = ?", item.TaskID).Find(&items).Error; err != nil {
			return err
		}
		var succCount, failCount, pendingCount, runningCount int
		for _, it := range items {
			switch it.Status {
			case model.TaskStatusSucceeded:
				succCount++
			case model.TaskStatusFailed, model.TaskStatusTimeout:
				failCount++
			case model.TaskStatusRunning:
				runningCount++
			default:
				pendingCount++
			}
		}

		parentStatus := model.TaskStatusPending
		var finishedAt *time.Time
		if pendingCount == 0 && runningCount == 0 {
			finishedAt = &now
			switch {
			case failCount == 0:
				parentStatus = model.TaskStatusSucceeded
			case succCount == 0:
				parentStatus = model.TaskStatusFailed
			default:
				parentStatus = model.TaskStatusPartialFailed
			}
		} else if runningCount > 0 || succCount > 0 || failCount > 0 {
			parentStatus = model.TaskStatusRunning
		}

		parentUpdates := map[string]any{
			"success_count": succCount,
			"failed_count":  failCount,
			"status":        parentStatus,
		}
		if finishedAt != nil {
			parentUpdates["finished_at"] = finishedAt
		}
		if err := tx.Model(&model.AsyncTask{}).Where("task_id = ?", item.TaskID).Updates(parentUpdates).Error; err != nil {
			return err
		}

		if err := loadParentTask(tx, item.TaskID, &parent); err != nil {
			return err
		}
		parent.Items = items
		return nil
	})
	if err != nil {
		return nil, nil, false, err
	}
	return &parent, &item, updated, nil
}

func loadParentTask(tx *gorm.DB, taskID string, dst *model.AsyncTask) error {
	return tx.Where("task_id = ?", taskID).First(dst).Error
}

// --- Distributed Cron Jobs & Runs ---

const metaKeyCronVersion = "cron_version"

// CronJobFilter filters cron_jobs queries.
type CronJobFilter struct {
	GroupName     string
	RouteStrategy string
	Enabled       *bool
	Keyword       string
}

// CronRunFilter filters paginated cron_job_runs history queries.
type CronRunFilter struct {
	JobID       uint64
	NodeID      string
	Status      string
	TriggerType string
	Limit       int
	Offset      int
}

// GetGlobalCronVersion returns the current global monotonic Cron snapshot version (0 if no changes yet).
func (s *Store) GetGlobalCronVersion(ctx context.Context) (uint64, error) {
	var meta model.SystemMeta
	err := s.db.WithContext(ctx).Where("key = ?", metaKeyCronVersion).First(&meta).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	ver, err := strconv.ParseUint(strings.TrimSpace(meta.Value), 10, 64)
	if err != nil {
		return 0, nil
	}
	return ver, nil
}

func incrementCronVersionTx(tx *gorm.DB) (uint64, error) {
	var cur uint64
	var meta model.SystemMeta
	err := tx.Where("key = ?", metaKeyCronVersion).First(&meta).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, err
	}
	if err == nil {
		if parsed, pErr := strconv.ParseUint(strings.TrimSpace(meta.Value), 10, 64); pErr == nil {
			cur = parsed
		}
	}
	next := cur + 1
	rec := model.SystemMeta{
		Key:       metaKeyCronVersion,
		Value:     strconv.FormatUint(next, 10),
		UpdatedAt: time.Now(),
	}
	if err := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "key"}},
		DoUpdates: clause.AssignmentColumns([]string{"value", "updated_at"}),
	}).Create(&rec).Error; err != nil {
		return 0, err
	}
	return next, nil
}

// CreateCronJob inserts a new CronJob and atomically bumps the global cron_version.
func (s *Store) CreateCronJob(ctx context.Context, job *model.CronJob) (uint64, error) {
	if job == nil {
		return 0, errors.New("store: nil cron job")
	}
	job.PrepareJSON()
	var ver uint64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		nextVer, err := incrementCronVersionTx(tx)
		if err != nil {
			return err
		}
		job.Version = nextVer
		if err := tx.Create(job).Error; err != nil {
			return err
		}
		ver = nextVer
		return nil
	})
	if err != nil {
		return 0, err
	}
	job.Hydrate()
	return ver, nil
}

// UpdateCronJob updates an existing CronJob and atomically bumps the global cron_version.
func (s *Store) UpdateCronJob(ctx context.Context, job *model.CronJob) (uint64, error) {
	if job == nil || job.ID == 0 {
		return 0, errors.New("store: valid cron job with id is required")
	}
	job.PrepareJSON()
	var ver uint64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.CronJob
		if err := tx.Where("id = ?", job.ID).First(&existing).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNotFound
			}
			return err
		}
		nextVer, err := incrementCronVersionTx(tx)
		if err != nil {
			return err
		}
		updates := map[string]any{
			"name":               job.Name,
			"group_name":         job.GroupName,
			"cron_expr":          job.CronExpr,
			"job_type":           job.JobType,
			"command":            job.Command,
			"http_method":        job.HTTPMethod,
			"http_headers_json":  job.HTTPHeadersJSON,
			"http_body":          job.HTTPBody,
			"work_dir":           job.WorkDir,
			"run_as_user":        job.RunAsUser,
			"env_json":           job.EnvJSON,
			"route_strategy":     job.RouteStrategy,
			"node_selector_json": job.NodeSelectorJSON,
			"concurrency_policy": job.ConcurrencyPolicy,
			"timeout_sec":        job.TimeoutSec,
			"max_retries":        job.MaxRetries,
			"retry_interval_sec": job.RetryIntervalSec,
			"enabled":            job.Enabled,
			"version":            nextVer,
			"updated_at":         time.Now(),
		}
		if err := tx.Model(&model.CronJob{}).Where("id = ?", job.ID).Updates(updates).Error; err != nil {
			return err
		}
		job.Version = nextVer
		job.CreatedAt = existing.CreatedAt
		ver = nextVer
		return nil
	})
	if err != nil {
		return 0, err
	}
	job.Hydrate()
	return ver, nil
}

// SetCronJobEnabled toggles a CronJob's enabled flag and atomically bumps global cron_version.
func (s *Store) SetCronJobEnabled(ctx context.Context, id uint64, enabled bool) (*model.CronJob, uint64, error) {
	var job model.CronJob
	var ver uint64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("id = ?", id).First(&job).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNotFound
			}
			return err
		}
		nextVer, err := incrementCronVersionTx(tx)
		if err != nil {
			return err
		}
		now := time.Now()
		if err := tx.Model(&model.CronJob{}).Where("id = ?", id).Updates(map[string]any{
			"enabled":    enabled,
			"version":    nextVer,
			"updated_at": now,
		}).Error; err != nil {
			return err
		}
		job.Enabled = enabled
		job.Version = nextVer
		job.UpdatedAt = now
		ver = nextVer
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	job.Hydrate()
	return &job, ver, nil
}

// DeleteCronJob deletes a CronJob by ID and atomically bumps global cron_version.
func (s *Store) DeleteCronJob(ctx context.Context, id uint64) (uint64, error) {
	var ver uint64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Where("id = ?", id).Delete(&model.CronJob{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrNotFound
		}
		nextVer, err := incrementCronVersionTx(tx)
		if err != nil {
			return err
		}
		ver = nextVer
		return nil
	})
	return ver, err
}

// GetCronJob fetches a single CronJob by ID and hydrates its JSON views.
func (s *Store) GetCronJob(ctx context.Context, id uint64) (*model.CronJob, error) {
	var job model.CronJob
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&job).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	job.Hydrate()
	return &job, nil
}

// ListCronJobs queries CronJob definitions with optional filters.
func (s *Store) ListCronJobs(ctx context.Context, filter CronJobFilter) ([]model.CronJob, error) {
	q := s.db.WithContext(ctx).Model(&model.CronJob{})
	if g := strings.TrimSpace(filter.GroupName); g != "" {
		q = q.Where("group_name = ?", g)
	}
	if rs := strings.TrimSpace(filter.RouteStrategy); rs != "" {
		q = q.Where("route_strategy = ?", strings.ToUpper(rs))
	}
	if filter.Enabled != nil {
		q = q.Where("enabled = ?", *filter.Enabled)
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("name LIKE ? OR command LIKE ? OR group_name LIKE ?", like, like, like)
	}
	var jobs []model.CronJob
	if err := q.Order("id DESC").Find(&jobs).Error; err != nil {
		return nil, err
	}
	for i := range jobs {
		jobs[i].Hydrate()
	}
	return jobs, nil
}

// UpsertCronRun idempotently archives a CronJobRun keyed by run_uuid.
// A late RUNNING frame will never overwrite an existing terminal record;
// terminal frames transition RUNNING -> terminal or remain idempotent on offline replay.
func (s *Store) UpsertCronRun(ctx context.Context, run *model.CronJobRun) error {
	if run == nil || strings.TrimSpace(run.RunUUID) == "" {
		return errors.New("store: cron run with run_uuid is required")
	}
	if strings.EqualFold(run.Status, "RUNNING") {
		return s.db.WithContext(ctx).Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "run_uuid"}},
			DoNothing: true,
		}).Create(run).Error
	}
	return s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "run_uuid"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"status", "exit_code", "ended_at_ms", "duration_ms", "output_tail", "error_msg",
		}),
	}).Create(run).Error
}

// GetCronRunByUUID retrieves a single archived CronJobRun by its global run_uuid.
func (s *Store) GetCronRunByUUID(ctx context.Context, runUUID string) (*model.CronJobRun, error) {
	var run model.CronJobRun
	if err := s.db.WithContext(ctx).Where("run_uuid = ?", runUUID).First(&run).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &run, nil
}

// ListCronRuns returns paginated CronJobRun history ordered newest-first, plus total count.
func (s *Store) ListCronRuns(ctx context.Context, filter CronRunFilter) ([]model.CronJobRun, int64, error) {
	q := s.db.WithContext(ctx).Model(&model.CronJobRun{})
	if filter.JobID > 0 {
		q = q.Where("job_id = ?", filter.JobID)
	}
	if nid := strings.TrimSpace(filter.NodeID); nid != "" {
		q = q.Where("node_id = ?", nid)
	}
	if st := strings.TrimSpace(filter.Status); st != "" {
		q = q.Where("status = ?", strings.ToUpper(st))
	}
	if tt := strings.TrimSpace(filter.TriggerType); tt != "" {
		q = q.Where("trigger_type = ?", strings.ToUpper(tt))
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	limit := filter.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var items []model.CronJobRun
	if err := q.Order("started_at_ms DESC, id DESC").Limit(limit).Offset(offset).Find(&items).Error; err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// ListRunningCronRuns returns all currently RUNNING CronJobRun records for a jobID (or all jobs if jobID==0).
func (s *Store) ListRunningCronRuns(ctx context.Context, jobID uint64) ([]model.CronJobRun, error) {
	q := s.db.WithContext(ctx).Model(&model.CronJobRun{}).Where("status = ?", "RUNNING")
	if jobID > 0 {
		q = q.Where("job_id = ?", jobID)
	}
	var items []model.CronJobRun
	if err := q.Order("started_at_ms DESC").Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

// --- Alert Channels, Rules & Events ---

// AlertEventFilter filters paginated alert_events queries.
type AlertEventFilter struct {
	RuleID      uint64
	Status      string
	Severity    string
	TargetType  string
	Fingerprint string
	Limit       int
	Offset      int
}

func (s *Store) CreateAlertChannel(ctx context.Context, ch *model.AlertChannel) error {
	if ch == nil {
		return errors.New("store: nil alert channel")
	}
	return s.db.WithContext(ctx).Create(ch).Error
}

func (s *Store) UpdateAlertChannel(ctx context.Context, ch *model.AlertChannel) error {
	if ch == nil || ch.ID == 0 {
		return errors.New("store: alert channel with id is required")
	}
	res := s.db.WithContext(ctx).Model(&model.AlertChannel{}).Where("id = ?", ch.ID).Updates(map[string]any{
		"name":                  ch.Name,
		"type":                  ch.Type,
		"encrypted_config_json": ch.EncryptedConfigJSON,
		"template_body":         ch.TemplateBody,
		"enabled":               ch.Enabled,
		"updated_at":            time.Now(),
	})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) GetAlertChannel(ctx context.Context, id uint64) (*model.AlertChannel, error) {
	var ch model.AlertChannel
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&ch).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &ch, nil
}

func (s *Store) ListAlertChannels(ctx context.Context) ([]model.AlertChannel, error) {
	var items []model.AlertChannel
	if err := s.db.WithContext(ctx).Order("id DESC").Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

func (s *Store) ListAlertChannelsByIDs(ctx context.Context, ids []uint64) ([]model.AlertChannel, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var items []model.AlertChannel
	if err := s.db.WithContext(ctx).Where("id IN ? AND enabled = ?", ids, true).Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

func (s *Store) DeleteAlertChannel(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.AlertChannel{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) CreateAlertRule(ctx context.Context, rule *model.AlertRule) error {
	if rule == nil {
		return errors.New("store: nil alert rule")
	}
	rule.PrepareJSON()
	if err := s.db.WithContext(ctx).Create(rule).Error; err != nil {
		return err
	}
	rule.Hydrate()
	return nil
}

func (s *Store) UpdateAlertRule(ctx context.Context, rule *model.AlertRule) error {
	if rule == nil || rule.ID == 0 {
		return errors.New("store: alert rule with id is required")
	}
	rule.PrepareJSON()
	res := s.db.WithContext(ctx).Model(&model.AlertRule{}).Where("id = ?", rule.ID).Updates(map[string]any{
		"name":              rule.Name,
		"target_type":       rule.TargetType,
		"condition_json":    rule.ConditionJSON,
		"cooldown_sec":      rule.CooldownSec,
		"mute_windows_json": rule.MuteWindowsJSON,
		"channel_ids_json":  rule.ChannelIDsJSON,
		"enabled":           rule.Enabled,
		"updated_at":        time.Now(),
	})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	rule.Hydrate()
	return nil
}

func (s *Store) SetAlertRuleEnabled(ctx context.Context, id uint64, enabled bool) (*model.AlertRule, error) {
	var rule model.AlertRule
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&rule).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	now := time.Now()
	if err := s.db.WithContext(ctx).Model(&model.AlertRule{}).Where("id = ?", id).Updates(map[string]any{
		"enabled":    enabled,
		"updated_at": now,
	}).Error; err != nil {
		return nil, err
	}
	rule.Enabled = enabled
	rule.UpdatedAt = now
	rule.Hydrate()
	return &rule, nil
}

func (s *Store) GetAlertRule(ctx context.Context, id uint64) (*model.AlertRule, error) {
	var rule model.AlertRule
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&rule).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	rule.Hydrate()
	return &rule, nil
}

func (s *Store) ListAlertRules(ctx context.Context, targetType string, enabledOnly bool) ([]model.AlertRule, error) {
	q := s.db.WithContext(ctx).Model(&model.AlertRule{})
	if tt := strings.TrimSpace(targetType); tt != "" {
		q = q.Where("target_type = ?", strings.ToUpper(tt))
	}
	if enabledOnly {
		q = q.Where("enabled = ?", true)
	}
	var items []model.AlertRule
	if err := q.Order("id DESC").Find(&items).Error; err != nil {
		return nil, err
	}
	for i := range items {
		items[i].Hydrate()
	}
	return items, nil
}

func (s *Store) DeleteAlertRule(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.AlertRule{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) CreateAlertEvent(ctx context.Context, ev *model.AlertEvent) error {
	if ev == nil {
		return errors.New("store: nil alert event")
	}
	if ev.Details != nil {
		ev.DetailJSON = model.MarshalJSONString(ev.Details, "{}")
	} else if ev.DetailJSON == "" {
		ev.DetailJSON = "{}"
	}
	if err := s.db.WithContext(ctx).Create(ev).Error; err != nil {
		return err
	}
	ev.Hydrate()
	return nil
}

func (s *Store) FindLatestAlertEventByFingerprint(ctx context.Context, ruleID uint64, fingerprint string) (*model.AlertEvent, error) {
	var ev model.AlertEvent
	err := s.db.WithContext(ctx).
		Where("rule_id = ? AND fingerprint = ?", ruleID, fingerprint).
		Order("fired_at DESC, id DESC").
		First(&ev).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	ev.Hydrate()
	return &ev, nil
}

func (s *Store) ResolveAlertEvent(ctx context.Context, id uint64, resolvedAt time.Time) (*model.AlertEvent, error) {
	var ev model.AlertEvent
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&ev).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if err := s.db.WithContext(ctx).Model(&model.AlertEvent{}).Where("id = ?", id).Updates(map[string]any{
		"status":      model.AlertStatusResolved,
		"resolved_at": &resolvedAt,
	}).Error; err != nil {
		return nil, err
	}
	ev.Status = model.AlertStatusResolved
	ev.ResolvedAt = &resolvedAt
	ev.Hydrate()
	return &ev, nil
}

// ResolveOpenAlertEvents marks all FIRING/SILENCED events matching ruleID+fingerprint as RESOLVED
// and returns the resolved events.
func (s *Store) ResolveOpenAlertEvents(ctx context.Context, ruleID uint64, fingerprint string, resolvedAt time.Time) ([]model.AlertEvent, error) {
	var open []model.AlertEvent
	if err := s.db.WithContext(ctx).
		Where("rule_id = ? AND fingerprint = ? AND status IN ?", ruleID, fingerprint, []string{model.AlertStatusFiring, model.AlertStatusSilenced}).
		Order("id DESC").
		Find(&open).Error; err != nil {
		return nil, err
	}
	if len(open) == 0 {
		return nil, nil
	}
	ids := make([]uint64, 0, len(open))
	for i := range open {
		ids = append(ids, open[i].ID)
	}
	if err := s.db.WithContext(ctx).Model(&model.AlertEvent{}).Where("id IN ?", ids).Updates(map[string]any{
		"status":      model.AlertStatusResolved,
		"resolved_at": &resolvedAt,
	}).Error; err != nil {
		return nil, err
	}
	for i := range open {
		open[i].Status = model.AlertStatusResolved
		open[i].ResolvedAt = &resolvedAt
		open[i].Hydrate()
	}
	return open, nil
}

func (s *Store) ListAlertEvents(ctx context.Context, filter AlertEventFilter) ([]model.AlertEvent, int64, error) {
	q := s.db.WithContext(ctx).Model(&model.AlertEvent{})
	if filter.RuleID > 0 {
		q = q.Where("rule_id = ?", filter.RuleID)
	}
	if st := strings.TrimSpace(filter.Status); st != "" {
		q = q.Where("status = ?", strings.ToUpper(st))
	}
	if sev := strings.TrimSpace(filter.Severity); sev != "" {
		q = q.Where("severity = ?", strings.ToUpper(sev))
	}
	if tt := strings.TrimSpace(filter.TargetType); tt != "" {
		q = q.Where("target_type = ?", strings.ToUpper(tt))
	}
	if fp := strings.TrimSpace(filter.Fingerprint); fp != "" {
		q = q.Where("fingerprint LIKE ?", "%"+fp+"%")
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	limit := filter.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var items []model.AlertEvent
	if err := q.Order("fired_at DESC, id DESC").Limit(limit).Offset(offset).Find(&items).Error; err != nil {
		return nil, 0, err
	}
	for i := range items {
		items[i].Hydrate()
	}
	return items, total, nil
}

// --- RBAC Users & Roles ---

func (s *Store) ListUsers(ctx context.Context) ([]model.User, error) {
	var items []model.User
	if err := s.db.WithContext(ctx).Order("id ASC").Find(&items).Error; err != nil {
		return nil, err
	}
	for i := range items {
		items[i].Hydrate()
	}
	return items, nil
}

func (s *Store) CreateUser(ctx context.Context, u *model.User) error {
	if u == nil {
		return errors.New("store: nil user")
	}
	u.PrepareJSON()
	if err := s.db.WithContext(ctx).Create(u).Error; err != nil {
		return err
	}
	u.Hydrate()
	return nil
}

func (s *Store) UpdateUser(ctx context.Context, u *model.User) error {
	if u == nil || u.ID == 0 {
		return errors.New("store: user with id is required")
	}
	u.PrepareJSON()
	updates := map[string]any{
		"display_name":       u.DisplayName,
		"email":              u.Email,
		"role":               u.Role,
		"status":             u.Status,
		"node_selector_json": u.NodeSelectorJSON,
		"updated_at":         time.Now(),
	}
	if strings.TrimSpace(u.PasswordHash) != "" {
		updates["password_hash"] = u.PasswordHash
	}
	res := s.db.WithContext(ctx).Model(&model.User{}).Where("id = ?", u.ID).Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	u.Hydrate()
	return nil
}

func (s *Store) DeleteUser(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.User{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) GetRoleByName(ctx context.Context, name string) (*model.Role, error) {
	var r model.Role
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&r).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	r.Hydrate()
	return &r, nil
}

func (s *Store) GetRoleByID(ctx context.Context, id uint64) (*model.Role, error) {
	var r model.Role
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&r).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	r.Hydrate()
	return &r, nil
}

func (s *Store) ListRoles(ctx context.Context) ([]model.Role, error) {
	var items []model.Role
	if err := s.db.WithContext(ctx).Order("id ASC").Find(&items).Error; err != nil {
		return nil, err
	}
	for i := range items {
		items[i].Hydrate()
	}
	return items, nil
}

func (s *Store) CreateRole(ctx context.Context, r *model.Role) error {
	if r == nil {
		return errors.New("store: nil role")
	}
	r.PrepareJSON()
	if err := s.db.WithContext(ctx).Create(r).Error; err != nil {
		return err
	}
	r.Hydrate()
	return nil
}

func (s *Store) UpdateRole(ctx context.Context, r *model.Role) error {
	if r == nil || r.ID == 0 {
		return errors.New("store: role with id is required")
	}
	r.PrepareJSON()
	res := s.db.WithContext(ctx).Model(&model.Role{}).Where("id = ?", r.ID).Updates(map[string]any{
		"display_name":       r.DisplayName,
		"description":        r.Description,
		"permissions_json":   r.PermissionsJSON,
		"node_selector_json": r.NodeSelectorJSON,
		"updated_at":         time.Now(),
	})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	r.Hydrate()
	return nil
}

func (s *Store) DeleteRole(ctx context.Context, id uint64) error {
	var r model.Role
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&r).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrNotFound
		}
		return err
	}
	if r.IsBuiltin {
		return errors.New("store: cannot delete built-in role")
	}
	return s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.Role{}).Error
}

// --- Append-Only Audit Logs (NO Update/Delete methods by security design) ---

// AuditLogFilter filters paginated audit_logs queries.
type AuditLogFilter struct {
	Module       string
	Action       string
	OperatorName string
	ResultStatus string
	Keyword      string
	Limit        int
	Offset       int
}

// AppendAuditLog inserts an immutable audit entry into audit_logs.
// By design, audit_logs exposes NO Update or Delete operations at the application layer.
func (s *Store) AppendAuditLog(ctx context.Context, entry *model.AuditLog) error {
	if entry == nil {
		return errors.New("store: nil audit log entry")
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
	return s.db.WithContext(ctx).Create(entry).Error
}

// GetAuditLog retrieves a single audit log entry by ID.
func (s *Store) GetAuditLog(ctx context.Context, id uint64) (*model.AuditLog, error) {
	var item model.AuditLog
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&item).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &item, nil
}

// ListAuditLogs queries paginated audit logs ordered newest-first.
func (s *Store) ListAuditLogs(ctx context.Context, filter AuditLogFilter) ([]model.AuditLog, int64, error) {
	q := s.db.WithContext(ctx).Model(&model.AuditLog{})
	if m := strings.TrimSpace(filter.Module); m != "" {
		q = q.Where("module = ?", strings.ToUpper(m))
	}
	if a := strings.TrimSpace(filter.Action); a != "" {
		q = q.Where("action = ?", strings.ToUpper(a))
	}
	if op := strings.TrimSpace(filter.OperatorName); op != "" {
		q = q.Where("operator_name = ?", op)
	}
	if rs := strings.TrimSpace(filter.ResultStatus); rs != "" {
		q = q.Where("result_status = ?", strings.ToUpper(rs))
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("target_summary LIKE ? OR action LIKE ? OR operator_name LIKE ? OR trace_id LIKE ?", like, like, like, like)
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	limit := filter.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var items []model.AuditLog
	if err := q.Order("created_at DESC, id DESC").Limit(limit).Offset(offset).Find(&items).Error; err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// --- Queue Connections & Pipelines (Phase 3.1) ---

// CreateQueueConnection persists a new QueueConnection.
func (s *Store) CreateQueueConnection(ctx context.Context, conn *model.QueueConnection) error {
	if conn == nil {
		return errors.New("store: nil queue connection")
	}
	conn.PrepareJSON()
	if conn.Status == "" {
		conn.Status = model.QueueConnStatusActive
	}
	if err := s.db.WithContext(ctx).Create(conn).Error; err != nil {
		return err
	}
	conn.Hydrate()
	return nil
}

// GetQueueConnection retrieves a single QueueConnection by ID together with its pipelines.
func (s *Store) GetQueueConnection(ctx context.Context, id uint64) (*model.QueueConnection, error) {
	var conn model.QueueConnection
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&conn).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	pipes, err := s.ListQueuePipelines(ctx, conn.ID)
	if err != nil {
		return nil, err
	}
	conn.Pipelines = pipes
	conn.Hydrate()
	return &conn, nil
}

// ListQueueConnections returns all configured QueueConnections with hydrated pipelines.
func (s *Store) ListQueueConnections(ctx context.Context) ([]model.QueueConnection, error) {
	var conns []model.QueueConnection
	if err := s.db.WithContext(ctx).Order("id ASC").Find(&conns).Error; err != nil {
		return nil, err
	}
	var allPipes []model.QueuePipeline
	if err := s.db.WithContext(ctx).Order("id ASC").Find(&allPipes).Error; err != nil {
		return nil, err
	}
	byConn := make(map[uint64][]model.QueuePipeline)
	for i := range allPipes {
		allPipes[i].Hydrate()
		byConn[allPipes[i].ConnectionID] = append(byConn[allPipes[i].ConnectionID], allPipes[i])
	}
	for i := range conns {
		conns[i].Pipelines = byConn[conns[i].ID]
		conns[i].Hydrate()
	}
	return conns, nil
}

// UpdateQueueConnection updates mutable fields of a QueueConnection.
func (s *Store) UpdateQueueConnection(ctx context.Context, conn *model.QueueConnection) error {
	if conn == nil || conn.ID == 0 {
		return errors.New("store: invalid queue connection")
	}
	conn.PrepareJSON()
	res := s.db.WithContext(ctx).Model(&model.QueueConnection{}).
		Where("id = ?", conn.ID).
		Updates(map[string]any{
			"name":                   conn.Name,
			"driver":                 conn.Driver,
			"encrypted_dsn":          conn.EncryptedDSN,
			"encrypted_options_json": conn.EncryptedOptionsJSON,
			"db_index":               conn.DBIndex,
			"tls_enabled":            conn.TLSEnabled,
			"key_prefix":             conn.KeyPrefix,
			"default_decoders_json":  conn.DefaultDecodersJSON,
			"status":                 conn.Status,
			"last_error":             conn.LastError,
			"updated_at":             time.Now(),
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	conn.Hydrate()
	return nil
}

// UpdateQueueConnectionStatus updates health status and last_error for a QueueConnection.
func (s *Store) UpdateQueueConnectionStatus(ctx context.Context, id uint64, status, lastErr string) error {
	if len(lastErr) > 500 {
		lastErr = lastErr[:500]
	}
	return s.db.WithContext(ctx).Model(&model.QueueConnection{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"status":     status,
			"last_error": lastErr,
			"updated_at": time.Now(),
		}).Error
}

// DeleteQueueConnection removes a QueueConnection and its child QueuePipelines in one transaction.
func (s *Store) DeleteQueueConnection(ctx context.Context, id uint64) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("connection_id = ?", id).Delete(&model.QueuePipeline{}).Error; err != nil {
			return err
		}
		res := tx.Where("id = ?", id).Delete(&model.QueueConnection{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// CreateQueuePipeline persists a QueuePipeline under an existing QueueConnection.
func (s *Store) CreateQueuePipeline(ctx context.Context, pipe *model.QueuePipeline) error {
	if pipe == nil || pipe.ConnectionID == 0 {
		return errors.New("store: invalid queue pipeline")
	}
	pipe.PrepareJSON()
	if err := s.db.WithContext(ctx).Create(pipe).Error; err != nil {
		return err
	}
	pipe.Hydrate()
	return nil
}

// GetQueuePipeline retrieves a QueuePipeline by ID.
func (s *Store) GetQueuePipeline(ctx context.Context, id uint64) (*model.QueuePipeline, error) {
	var pipe model.QueuePipeline
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&pipe).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	pipe.Hydrate()
	return &pipe, nil
}

// ListQueuePipelines lists all pipelines configured for a connection (or all pipelines when connID == 0).
func (s *Store) ListQueuePipelines(ctx context.Context, connID uint64) ([]model.QueuePipeline, error) {
	q := s.db.WithContext(ctx).Model(&model.QueuePipeline{})
	if connID > 0 {
		q = q.Where("connection_id = ?", connID)
	}
	var items []model.QueuePipeline
	if err := q.Order("id ASC").Find(&items).Error; err != nil {
		return nil, err
	}
	for i := range items {
		items[i].Hydrate()
	}
	return items, nil
}

// UpdateQueuePipeline updates an existing QueuePipeline.
func (s *Store) UpdateQueuePipeline(ctx context.Context, pipe *model.QueuePipeline) error {
	if pipe == nil || pipe.ID == 0 {
		return errors.New("store: invalid queue pipeline")
	}
	pipe.PrepareJSON()
	res := s.db.WithContext(ctx).Model(&model.QueuePipeline{}).
		Where("id = ?", pipe.ID).
		Updates(map[string]any{
			"queue_pattern":      pipe.QueuePattern,
			"queue_layout":       pipe.QueueLayout,
			"dlq_name":           pipe.DLQName,
			"delayed_zset_name":  pipe.DelayedZSetName,
			"decoder_chain_json": pipe.DecoderChainJSON,
			"updated_at":         time.Now(),
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	pipe.Hydrate()
	return nil
}

// DeleteQueuePipeline deletes a QueuePipeline by ID.
func (s *Store) DeleteQueuePipeline(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.QueuePipeline{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

// --- OIDC User Provisioning & Agent Releases (Phase 3.2) ---

// GetUserByOIDCSubject looks up a console user by their external OIDC subject identifier.
func (s *Store) GetUserByOIDCSubject(ctx context.Context, subject string) (*model.User, error) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return nil, ErrNotFound
	}
	var u model.User
	if err := s.db.WithContext(ctx).Where("oidc_subject = ?", subject).First(&u).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	u.Hydrate()
	return &u, nil
}

// UpsertOIDCUser links or provisions an OIDC console user, syncing role, display name, email, and last_login_at.
func (s *Store) UpsertOIDCUser(ctx context.Context, ident *auth.OIDCIdentity, autoCreate bool) (*model.User, error) {
	if ident == nil || strings.TrimSpace(ident.Subject) == "" {
		return nil, errors.New("store: invalid OIDC identity")
	}
	now := time.Now()

	existing, err := s.GetUserByOIDCSubject(ctx, ident.Subject)
	if err == nil {
		if !strings.EqualFold(existing.Status, "ACTIVE") {
			return nil, errors.New("account is disabled")
		}
		existing.DisplayName = ident.DisplayName
		if ident.Email != "" {
			existing.Email = ident.Email
		}
		if ident.MappedRole != "" {
			existing.Role = ident.MappedRole
		}
		existing.AuthProvider = "oidc"
		existing.LastLoginAt = &now
		if err := s.db.WithContext(ctx).Model(&model.User{}).Where("id = ?", existing.ID).Updates(map[string]any{
			"display_name":  existing.DisplayName,
			"email":         existing.Email,
			"role":          existing.Role,
			"auth_provider": "oidc",
			"last_login_at": &now,
			"updated_at":    now,
		}).Error; err != nil {
			return nil, err
		}
		return existing, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	if !autoCreate {
		return nil, errors.New("OIDC user does not exist and auto-provisioning is disabled")
	}

	// Ensure unique username if local account already occupies the preferred username.
	username := strings.TrimSpace(ident.Username)
	if username == "" {
		username = "oidc_user"
	}
	candidate := username
	for suffix := 1; suffix <= 20; suffix++ {
		var cnt int64
		if err := s.db.WithContext(ctx).Model(&model.User{}).Where("username = ?", candidate).Count(&cnt).Error; err != nil {
			return nil, err
		}
		if cnt == 0 {
			break
		}
		candidate = fmt.Sprintf("%s_%d", username, suffix)
	}

	// Random unguessable password hash so local password login is effectively impossible for OIDC accounts.
	randSecret, _ := crypto.GenerateRandomToken("oidc_pw_", 24)
	pwHash, err := auth.HashPassword(randSecret)
	if err != nil {
		return nil, err
	}
	role := strings.TrimSpace(ident.MappedRole)
	if role == "" {
		role = "viewer"
	}

	user := &model.User{
		Username:     candidate,
		DisplayName:  ident.DisplayName,
		Email:        ident.Email,
		PasswordHash: pwHash,
		Role:         role,
		AuthProvider: "oidc",
		OIDCSubject:  ident.Subject,
		Status:       "ACTIVE",
		LastLoginAt:  &now,
	}
	user.PrepareJSON()
	if err := s.db.WithContext(ctx).Create(user).Error; err != nil {
		return nil, err
	}
	user.Hydrate()
	return user, nil
}

// CreateAgentRelease persists a newly uploaded multi-arch Agent release metadata record.
func (s *Store) CreateAgentRelease(ctx context.Context, rel *model.AgentRelease) error {
	if rel == nil {
		return errors.New("store: nil agent release")
	}
	rel.PrepareJSON()
	if err := s.db.WithContext(ctx).Create(rel).Error; err != nil {
		return err
	}
	rel.Hydrate()
	return nil
}

// GetAgentRelease retrieves an AgentRelease by ID.
func (s *Store) GetAgentRelease(ctx context.Context, id uint64) (*model.AgentRelease, error) {
	var rel model.AgentRelease
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&rel).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	rel.Hydrate()
	return &rel, nil
}

// ListAgentReleases lists all Agent releases ordered newest-first.
func (s *Store) ListAgentReleases(ctx context.Context, osFilter, archFilter string) ([]model.AgentRelease, error) {
	q := s.db.WithContext(ctx).Model(&model.AgentRelease{})
	if v := strings.ToLower(strings.TrimSpace(osFilter)); v != "" {
		q = q.Where("os = ?", v)
	}
	if v := strings.ToLower(strings.TrimSpace(archFilter)); v != "" {
		q = q.Where("arch = ?", v)
	}
	var items []model.AgentRelease
	if err := q.Order("created_at DESC, id DESC").Find(&items).Error; err != nil {
		return nil, err
	}
	for i := range items {
		items[i].Hydrate()
	}
	return items, nil
}

// DeleteAgentRelease removes an AgentRelease record by ID.
func (s *Store) DeleteAgentRelease(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&model.AgentRelease{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}
