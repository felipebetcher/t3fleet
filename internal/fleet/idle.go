package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/flemzord/t3fleet/internal/proxy"
	"github.com/flemzord/t3fleet/pkg/provider"
)

var errUnknownActivity = errors.New("fleet: T3 activity is unknown; automatic stop refused")
var errAgentBusy = errors.New("fleet: T3 work is active; automatic stop refused")

func (m *Manager) idleLoop() {
	ticker := time.NewTicker(m.opts.IdleCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			_ = m.CheckIdle(m.ctx)
		}
	}
}

// CheckIdle makes one bounded sweep. It never creates, starts or deletes a VM.
// Busy lifecycle locks are skipped; failures hold the VM awake indefinitely.
func (m *Manager) CheckIdle(ctx context.Context) error {
	if m.opts.IdleTimeout == 0 {
		return nil
	}
	var result error
	for _, machine := range m.List() {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err)
		}
		h, err := m.handle(machine.ID)
		if err != nil || !h.operation.TryLock() {
			continue
		}
		func() {
			defer h.operation.Unlock()
			current, err := m.handle(machine.ID)
			if err != nil || current != h {
				return
			}
			r := m.copy(h)
			// Its runtime never answered, so nobody has worked there: it only costs.
			// Starting it again tries the hook again.
			if r.RemoteID != "" && r.Token == "" && r.State != "stopped" {
				if h.unready.IsZero() {
					h.unready = m.opts.Now()
				}
				if m.opts.Now().Sub(h.unready) >= m.opts.IdleTimeout {
					result = errors.Join(result, m.stopLocked(ctx, h, "never-ready"))
				}
				return
			}
			h.unready = time.Time{}
			if h.activity == nil || r.State != "ready" || r.RemoteID == "" || r.Token == "" {
				return
			}
			checkCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			gone := false
			probe := func() (bool, error) {
				remote, err := m.opts.Providers[r.Provider].Get(checkCtx, r.RemoteID)
				gone = err == nil && remote.State == provider.StateStopped
				if err != nil || remote.State != provider.StateRunning {
					return false, errUnknownActivity
				}
				busy, err := m.agentActivity(checkCtx, h)
				if err == nil {
					h.busy = busy
				}
				return busy, err
			}
			err = h.activity.Check(m.opts.IdleTimeout, probe, func() error {
				// A second fresh read immediately precedes stop. Useful proxy work is
				// excluded by Activity.Check throughout both reads and the provider stop.
				busy, err := probe()
				if err != nil {
					return err
				}
				if busy {
					return errAgentBusy
				}
				if err := checkCtx.Err(); err != nil {
					return err
				}
				// Saving a machine's disk takes longer than reading its activity.
				err = m.stopLocked(ctx, h, "idle-timeout")
				if err != nil {
					m.note(h, "was not seen to stop", err)
				}
				return err
			})
			if gone {
				// It stopped without us, or our own stop ended after we gave up on
				// it. Recorded as ready, it would pass for a warm machine.
				err = m.stopped(h, "provider")
				h.activity.Suspend()
				// Whoever was at work there waits for a machine that nobody wakes.
				// Once an hour: one that keeps stopping is not to be fought.
				if err == nil && h.busy && m.opts.Now().Sub(h.revived) >= time.Hour {
					h.busy, h.revived = false, m.opts.Now()
					err = m.revive(ctx, h)
				}
			}
			result = errors.Join(result, err)
		}()
	}
	return result
}

func (m *Manager) revive(ctx context.Context, h *machineHandle) error {
	ctx, cancel := context.WithTimeout(ctx, 2*m.opts.ReadyTimeout)
	defer cancel()
	err := m.ensure(ctx, h, true)
	if err == nil {
		h.activity.Awake()
	}
	m.note(h, "woken, its threads were at work", err)
	return err
}

// note leaves a trace of what no request asked for.
func (m *Manager) note(h *machineHandle, what string, err error) {
	r := m.copy(h)
	fmt.Fprintf(os.Stderr, "%s t3fleet: %s (%s) %s", m.opts.Now().Format(time.RFC3339), r.Name, r.RemoteID, what)
	if err != nil {
		fmt.Fprintf(os.Stderr, ": %v", err)
	}
	fmt.Fprintln(os.Stderr)
}

func (m *Manager) agentActivity(ctx context.Context, h *machineHandle) (bool, error) {
	// Opening a connection runs commands on the machine, and this repeats every
	// few seconds: ask over the one already open.
	up := m.way(h)
	if up == nil {
		opened, err := m.connect(ctx, h)
		if err != nil {
			return false, errUnknownActivity
		}
		defer closeEndpoint(opened.Endpoint)
		up = &opened
	}
	busy, err := readActivity(ctx, *up)
	if err != nil && up.Lost != nil {
		up.Lost()
	}
	return busy, err
}

func readActivity(ctx context.Context, up proxy.Upstream) (bool, error) {
	endpoint := up.Endpoint
	client, base, err := endpointClient(endpoint)
	if err != nil {
		return false, errUnknownActivity
	}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base, nil)
	if err != nil {
		return false, errUnknownActivity
	}
	applyEndpoint(req, endpoint, "/api/orchestration/shell")
	req.Header.Set("Authorization", "Bearer "+up.Token)
	req.Header.Set("X-T3-Orchestration-Protocol", "2")
	response, err := client.Do(req)
	if err != nil {
		return false, errUnknownActivity
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return false, errUnknownActivity
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, (4<<20)+1))
	if err != nil || len(data) > 4<<20 {
		return false, errUnknownActivity
	}
	return shellBusy(data)
}

// The same busy markers used by t3boat's watchdog, with stricter shape/status
// validation: missing, malformed or future status data cannot authorize a stop.
func shellBusy(data []byte) (bool, error) {
	var shell struct {
		Threads  *[]map[string]json.RawMessage `json:"threads"`
		Archived *[]map[string]json.RawMessage `json:"archivedThreads"`
	}
	if json.Unmarshal(data, &shell) != nil || shell.Threads == nil || shell.Archived == nil {
		return false, errUnknownActivity
	}
	for _, rows := range [][]map[string]json.RawMessage{*shell.Threads, *shell.Archived} {
		for _, row := range rows {
			if row == nil {
				return false, errUnknownActivity
			}
			for _, key := range []string{"activeRunId", "activityRunStatus", "pendingRuntimeRequest"} {
				raw, exists := row[key]
				if key == "activeRunId" && !exists {
					return false, errUnknownActivity
				}
				if exists && string(raw) != "null" {
					return true, nil
				}
			}
			if raw, exists := row["pendingBackgroundTasks"]; exists {
				var pending []json.RawMessage
				if string(raw) == "null" || json.Unmarshal(raw, &pending) != nil {
					return false, errUnknownActivity
				}
				if len(pending) > 0 {
					return true, nil
				}
			}
			if raw, exists := row["blockedOnThreadWait"]; exists {
				var blocked bool
				if json.Unmarshal(raw, &blocked) != nil {
					return false, errUnknownActivity
				}
				if blocked {
					return true, nil
				}
			}
			var status string
			if json.Unmarshal(row["status"], &status) != nil {
				return false, errUnknownActivity
			}
			switch status {
			case "queued", "preparing", "starting", "running", "waiting":
				return true, nil
			case "idle", "completed", "interrupted", "failed", "cancelled", "rolled_back":
			default:
				return false, errUnknownActivity
			}
		}
	}
	return false, nil
}
