package procmgr

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"server-center/pkg/processdriver/mock"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

func TestManagerExecuteCommands(t *testing.T) {
	tmp := t.TempDir()
	mockDrv, err := mock.New(mock.Options{
		LogDir:      filepath.Join(tmp, "logs"),
		ConfDir:     filepath.Join(tmp, "conf.d"),
		LogInterval: -1, // disable background ticks for deterministic unit test
	})
	if err != nil {
		t.Fatalf("mock.New: %v", err)
	}
	defer mockDrv.Close()

	mgr := New(mockDrv)
	ctx := context.Background()

	avail := mgr.AvailableDrivers(ctx)
	if len(avail) != 1 || avail[0] != "mock" {
		t.Fatalf("expected [mock] driver, got %v", avail)
	}

	// PROC_LIST
	listRes := mgr.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "c1",
		Action:    scv1.CommandAction_COMMAND_ACTION_PROC_LIST,
	})
	if listRes.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED || len(listRes.Processes) != 4 {
		t.Fatalf("PROC_LIST failed: %+v", listRes)
	}

	// PROC_STOP group
	stopRes := mgr.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "c2",
		Action:    scv1.CommandAction_COMMAND_ACTION_PROC_STOP,
		Target: &scv1.CommandRequest_ProcTarget{
			ProcTarget: &scv1.ProcessActionTarget{
				Driver:      "mock",
				ProgramName: "order-worker:*",
			},
		},
	})
	if stopRes.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
		t.Fatalf("PROC_STOP failed: %+v", stopRes)
	}
	for _, p := range stopRes.Processes {
		if p.Group == "order-worker" && p.State != scv1.ProcessState_PROCESS_STATE_STOPPED {
			t.Fatalf("expected order-worker stopped in snapshot, got %+v", p)
		}
	}

	// PROC_WRITE_CONF + autoReload
	writeRes := mgr.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId:  "c3",
		TimeoutSec: 5,
		Action:     scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF,
		Target: &scv1.CommandRequest_ProcTarget{
			ProcTarget: &scv1.ProcessActionTarget{
				Driver:        "mock",
				ConfigName:    "billing.conf",
				ConfigContent: "[program:billing]\ncommand=/bin/billing\nautostart=true\n",
			},
		},
	})
	if writeRes.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
		t.Fatalf("PROC_WRITE_CONF failed: %+v", writeRes)
	}
	foundBilling := false
	for _, p := range writeRes.Processes {
		if p.Group == "billing" && p.State == scv1.ProcessState_PROCESS_STATE_RUNNING {
			foundBilling = true
		}
	}
	if !foundBilling {
		t.Fatalf("expected billing process RUNNING after write+reload, got %+v", writeRes.Processes)
	}

	// Reject traversal in PROC_WRITE_CONF
	badRes := mgr.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "c4",
		Action:    scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF,
		Target: &scv1.CommandRequest_ProcTarget{
			ProcTarget: &scv1.ProcessActionTarget{
				Driver:        "mock",
				ConfigName:    "../evil.conf",
				ConfigContent: "x",
			},
		},
	})
	if badRes.Status != scv1.CommandStatus_COMMAND_STATUS_FAILED {
		t.Fatalf("expected FAILED for path traversal, got %+v", badRes)
	}
	_ = time.Second
}
