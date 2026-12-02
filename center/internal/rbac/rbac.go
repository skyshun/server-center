package rbac

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"server-center/center/internal/auth"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
)

// Built-in role names.
const (
	RoleSuperAdmin  = "super_admin"
	RoleOpsEngineer = "ops_engineer"
	RoleViewer      = "viewer"
)

// Fine-grained permission codes.
const (
	PermAll            = "*"
	PermNodeRead       = "node:read"
	PermNodeWrite      = "node:write"
	PermTokenRead      = "token:read"
	PermTokenWrite     = "token:write"
	PermProcessRead    = "process:read"
	PermProcessOperate = "process:operate"
	PermProcessConfig  = "process:config"
	PermCronRead       = "cron:read"
	PermCronWrite      = "cron:write"
	PermCronOperate    = "cron:operate"
	PermAlertRead      = "alert:read"
	PermAlertWrite     = "alert:write"
	PermQueueRead      = "queue:read"
	PermQueueOperate   = "queue:operate"
	PermRBACRead       = "rbac:read"
	PermRBACWrite      = "rbac:write"
	PermAuditRead      = "audit:read"
	PermUpgradeWrite   = "upgrade:write"
)

// PermissionMeta describes a permission code for console UI rendering.
type PermissionMeta struct {
	Code        string `json:"code"`
	Module      string `json:"module"`
	Description string `json:"description"`
}

// Catalog returns the complete list of supported permission codes.
func Catalog() []PermissionMeta {
	return []PermissionMeta{
		{Code: PermAll, Module: "SYSTEM", Description: "全局超级权限（所有模块与全部节点）"},
		{Code: PermNodeRead, Module: "NODE", Description: "查看节点资产与监控指标"},
		{Code: PermNodeWrite, Module: "NODE", Description: "编辑节点标签/名称及删除节点"},
		{Code: PermTokenRead, Module: "NODE", Description: "查看节点引导注册令牌"},
		{Code: PermTokenWrite, Module: "NODE", Description: "签发与吊销引导注册令牌"},
		{Code: PermProcessRead, Module: "PROCESS", Description: "查看常驻进程状态与实时日志"},
		{Code: PermProcessOperate, Module: "PROCESS", Description: "启停、重启与重载受管进程"},
		{Code: PermProcessConfig, Module: "PROCESS", Description: "编辑并下发受管进程托管配置"},
		{Code: PermCronRead, Module: "CRON", Description: "查看定时任务编排与执行历史"},
		{Code: PermCronWrite, Module: "CRON", Description: "新建、编辑、启停与删除定时任务"},
		{Code: PermCronOperate, Module: "CRON", Description: "手动立即补跑与远程强杀定时任务"},
		{Code: PermAlertRead, Module: "ALERT", Description: "查看告警渠道、规则与事件记录"},
		{Code: PermAlertWrite, Module: "ALERT", Description: "管理告警渠道、规则、测试发送与恢复"},
		{Code: PermQueueRead, Module: "QUEUE", Description: "查看消息队列水位与无损预览"},
		{Code: PermQueueOperate, Module: "QUEUE", Description: "死信重推、队列管理与清空操作"},
		{Code: PermRBACRead, Module: "RBAC", Description: "查看用户与角色授权配置"},
		{Code: PermRBACWrite, Module: "RBAC", Description: "管理用户、角色权限与节点标签作用域"},
		{Code: PermAuditRead, Module: "AUDIT", Description: "查看不可篡改安全操作审计与 Diff"},
		{Code: PermUpgradeWrite, Module: "UPGRADE", Description: "上传 Agent 版本包与执行灰度自升级"},
	}
}

var (
	// ErrForbidden indicates the principal lacks the required functional permission code.
	ErrForbidden = errors.New("rbac: permission denied")
	// ErrNodeScopeDenied indicates a target node lies outside the principal's Label Selector scope.
	ErrNodeScopeDenied = errors.New("rbac: target node outside authorized label scope")
	// ErrUserDisabled indicates the operator account has been disabled.
	ErrUserDisabled = errors.New("rbac: user account is disabled")
)

// Subject represents the resolved effective permissions and node Label Selector for a request principal.
type Subject struct {
	UserID       uint64            `json:"user_id"`
	Username     string            `json:"username"`
	Role         string            `json:"role"`
	Permissions  []string          `json:"permissions"`
	NodeSelector map[string]string `json:"node_selector"`
}

// IsSuperAdmin reports whether the subject has unrestricted global access.
func (s *Subject) IsSuperAdmin() bool {
	if s == nil {
		return false
	}
	if strings.EqualFold(s.Role, RoleSuperAdmin) {
		return true
	}
	for _, p := range s.Permissions {
		if p == PermAll {
			return true
		}
	}
	return false
}

// HasPermission checks whether Subject holds perm (supporting exact match, "*", and "<prefix>:*").
func (s *Subject) HasPermission(perm string) bool {
	if s == nil {
		return false
	}
	perm = strings.TrimSpace(perm)
	if perm == "" {
		return true
	}
	if s.IsSuperAdmin() {
		return true
	}
	for _, granted := range s.Permissions {
		if granted == PermAll || granted == perm {
			return true
		}
		if strings.HasSuffix(granted, ":*") {
			prefix := strings.TrimSuffix(granted, "*")
			if strings.HasPrefix(perm, prefix) {
				return true
			}
		}
	}
	return false
}

// MatchesNode reports whether node falls within Subject's NodeSelector label scope.
func (s *Subject) MatchesNode(node *model.Node) bool {
	if s == nil {
		return false
	}
	if s.IsSuperAdmin() || len(s.NodeSelector) == 0 {
		return true
	}
	if node == nil {
		return false
	}
	if node.Labels == nil && node.LabelsJSON != "" {
		node.Hydrate()
	}
	for k, v := range s.NodeSelector {
		if node.Labels[k] != v {
			return false
		}
	}
	return true
}

// Enforcer evaluates 2D RBAC authorization: functional permission codes + Node Label Selector scope.
type Enforcer struct {
	store *store.Store
}

// New creates an RBAC Enforcer backed by Store.
func New(st *store.Store) *Enforcer {
	return &Enforcer{store: st}
}

// ResolveSubject loads the live User and Role from Store and computes effective permissions and node scope.
func (e *Enforcer) ResolveSubject(ctx context.Context, claims *auth.UserClaims) (*Subject, error) {
	if claims == nil {
		return nil, ErrForbidden
	}

	roleName := strings.TrimSpace(claims.Role)
	userSelector := map[string]string{}

	if e.store != nil && claims.UserID > 0 {
		u, err := e.store.GetUserByID(ctx, claims.UserID)
		if err == nil {
			if !strings.EqualFold(u.Status, "ACTIVE") {
				return nil, ErrUserDisabled
			}
			roleName = u.Role
			maps.Copy(userSelector, u.NodeSelector)
		}
	}

	var perms []string
	roleSelector := map[string]string{}

	if e.store != nil && roleName != "" {
		if role, err := e.store.GetRoleByName(ctx, roleName); err == nil {
			perms = append(perms, role.Permissions...)
			maps.Copy(roleSelector, role.NodeSelector)
		}
	}
	if len(perms) == 0 {
		perms = defaultRolePermissions(roleName)
	}

	mergedScope := map[string]string{}
	if !strings.EqualFold(roleName, RoleSuperAdmin) {
		maps.Copy(mergedScope, roleSelector)
		maps.Copy(mergedScope, userSelector)
	}

	return &Subject{
		UserID:       claims.UserID,
		Username:     claims.Username,
		Role:         roleName,
		Permissions:  perms,
		NodeSelector: mergedScope,
	}, nil
}

// Authorize enforces a functional permission code for the authenticated operator.
func (e *Enforcer) Authorize(ctx context.Context, claims *auth.UserClaims, perm string) (*Subject, error) {
	sub, err := e.ResolveSubject(ctx, claims)
	if err != nil {
		return nil, err
	}
	if !sub.HasPermission(perm) {
		return sub, fmt.Errorf("%w: missing permission %q for role %q", ErrForbidden, perm, sub.Role)
	}
	return sub, nil
}

// AuthorizeNodes enforces BOTH functional permission perm AND that EVERY node in nodeIDs
// matches the operator's Label Selector scope.
func (e *Enforcer) AuthorizeNodes(ctx context.Context, claims *auth.UserClaims, perm string, nodeIDs []string) (*Subject, error) {
	sub, err := e.Authorize(ctx, claims, perm)
	if err != nil {
		return sub, err
	}
	if sub.IsSuperAdmin() || len(sub.NodeSelector) == 0 {
		return sub, nil
	}
	for _, nid := range nodeIDs {
		nid = strings.TrimSpace(nid)
		if nid == "" {
			continue
		}
		node, err := e.store.GetNode(ctx, nid)
		if err != nil {
			return sub, fmt.Errorf("%w: node %s cannot be verified against scope %v", ErrNodeScopeDenied, nid, sub.NodeSelector)
		}
		if !sub.MatchesNode(node) {
			return sub, fmt.Errorf("%w: node %s (%v) does not match authorized scope %v", ErrNodeScopeDenied, nid, node.Labels, sub.NodeSelector)
		}
	}
	return sub, nil
}

// AuthorizeCronSelector validates that a Cron job's target selector cannot exceed the operator's NodeSelector scope.
func (e *Enforcer) AuthorizeCronSelector(ctx context.Context, claims *auth.UserClaims, perm string, sel model.CronNodeSelector) (*Subject, error) {
	sub, err := e.Authorize(ctx, claims, perm)
	if err != nil {
		return sub, err
	}
	if sub.IsSuperAdmin() || len(sub.NodeSelector) == 0 {
		return sub, nil
	}

	// If explicit node_ids are specified, every node_id must match the operator's label scope.
	if len(sel.NodeIDs) > 0 {
		return e.AuthorizeNodes(ctx, claims, perm, sel.NodeIDs)
	}

	// For label-selected BROADCAST / RANDOM jobs, the job's label selector MUST be a subset of
	// (i.e. constrain at least every key=value in) the operator's authorized NodeSelector.
	for k, v := range sub.NodeSelector {
		if sel.Labels[k] != v {
			return sub, fmt.Errorf("%w: selector labels %v must include authorized scope %v", ErrNodeScopeDenied, sel.Labels, sub.NodeSelector)
		}
	}
	return sub, nil
}

// FilterNodes returns only the subset of nodes visible within sub's NodeSelector scope.
func FilterNodes(sub *Subject, nodes []model.Node) []model.Node {
	if sub == nil || sub.IsSuperAdmin() || len(sub.NodeSelector) == 0 {
		return nodes
	}
	out := make([]model.Node, 0, len(nodes))
	for i := range nodes {
		if sub.MatchesNode(&nodes[i]) {
			out = append(out, nodes[i])
		}
	}
	return out
}

func defaultRolePermissions(roleName string) []string {
	switch strings.ToLower(strings.TrimSpace(roleName)) {
	case RoleSuperAdmin:
		return []string{PermAll}
	case RoleOpsEngineer:
		return []string{
			PermNodeRead, PermNodeWrite,
			PermProcessRead, PermProcessOperate, PermProcessConfig,
			PermCronRead, PermCronWrite, PermCronOperate,
			PermAlertRead, PermAlertWrite,
			PermQueueRead, PermQueueOperate,
			PermAuditRead,
		}
	case RoleViewer:
		return []string{
			PermNodeRead, PermProcessRead, PermCronRead, PermAlertRead, PermQueueRead, PermAuditRead,
		}
	default:
		return nil
	}
}
