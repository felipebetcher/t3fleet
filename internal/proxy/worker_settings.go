package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
)

// Desktop saves the fleet's settings on the local controller, which runs the
// same T3 version as the workers. A worker copies the ones that differ each
// time it is prepared for a thread, so a setting such as branch naming applies
// where the thread runs.

// machineSettings describe the T3 server itself rather than the user's
// preferences, so each worker keeps its own: enableWorkerAgents owns the
// provider instances, and the controller's link and icon settings are not the
// worker's.
var machineSettings = map[string]bool{
	"providerInstances":         true,
	"linkedEnvironmentsEnabled": true,
	"environmentIcon":           true,
}

// readSettings returns a T3 server's effective settings.
func (d *dispatcher) readSettings(ctx context.Context, worker DispatchWorker) (map[string]any, error) {
	var settings map[string]any
	read := map[string]any{"_tag": "Request", "id": "settings-read", "tag": "server.getConfig", "headers": []any{}, "payload": map[string]any{}}
	if err := d.rpcTo(ctx, worker, read, nil, func(reply map[string]any) error {
		exit, _ := reply["exit"].(map[string]any)
		value, _ := exit["value"].(map[string]any)
		if s, ok := value["settings"].(map[string]any); ok && exit["_tag"] == "Success" {
			settings = s
		}
		return nil
	}); err != nil || settings == nil {
		return nil, errors.New("could not read T3 settings")
	}
	return settings, nil
}

// settingsPatch returns the user settings of the controller that the worker
// does not already have.
func settingsPatch(controller, worker map[string]any) map[string]any {
	patch := map[string]any{}
	for key, value := range controller {
		if machineSettings[key] || reflect.DeepEqual(worker[key], value) {
			continue
		}
		patch[key] = value
	}
	return patch
}

// syncWorkerSettings applies the controller's settings to a worker.
func (d *dispatcher) syncWorkerSettings(ctx context.Context, worker DispatchWorker) error {
	controller, err := d.readSettings(ctx, d.onDemand.Controller)
	if err != nil {
		return err
	}
	current, err := d.readSettings(ctx, worker)
	if err != nil {
		return err
	}
	patch := settingsPatch(controller, current)
	if len(patch) == 0 {
		return nil
	}
	var failure any
	ok := false
	update := map[string]any{"_tag": "Request", "id": "settings-sync", "tag": "server.updateSettings", "headers": []any{},
		"payload": map[string]any{"patch": patch}}
	if err := d.rpcTo(ctx, worker, update, nil, func(reply map[string]any) error {
		exit, _ := reply["exit"].(map[string]any)
		if exit["_tag"] == "Success" {
			ok = true
		} else {
			failure = exit
		}
		return nil
	}); err != nil {
		return fmt.Errorf("could not apply the fleet settings on the worker: %w", err)
	}
	if !ok {
		keys := make([]string, 0, len(patch))
		for key := range patch {
			keys = append(keys, key)
		}
		// Settings hold preferences, not credentials (providerInstances is
		// excluded above), so T3's refusal can be logged as is.
		detail, _ := json.Marshal(failure)
		if len(detail) > 600 {
			detail = detail[:600]
		}
		return fmt.Errorf("could not apply the fleet settings %v on the worker: %s", keys, detail)
	}
	return nil
}
