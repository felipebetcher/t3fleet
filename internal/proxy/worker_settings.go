package proxy

import (
	"context"
	"errors"
	"maps"
)

// Desktop saves the fleet's settings on the local controller, which runs the
// same T3 version as the workers. A worker copies them each time it is
// prepared for a thread, so a setting such as branch naming applies where the
// thread runs. providerInstances stays per worker: enableWorkerAgents owns it.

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

// syncWorkerSettings applies the controller's settings to a worker.
func (d *dispatcher) syncWorkerSettings(ctx context.Context, worker DispatchWorker) error {
	settings, err := d.readSettings(ctx, d.onDemand.Controller)
	if err != nil {
		return err
	}
	patch := maps.Clone(settings)
	delete(patch, "providerInstances")
	if len(patch) == 0 {
		return nil
	}
	ok := false
	update := map[string]any{"_tag": "Request", "id": "settings-sync", "tag": "server.updateSettings", "headers": []any{},
		"payload": map[string]any{"patch": patch}}
	if err := d.rpcTo(ctx, worker, update, nil, func(reply map[string]any) error {
		if exit, yes := reply["exit"].(map[string]any); yes && exit["_tag"] == "Success" {
			ok = true
		}
		return nil
	}); err != nil || !ok {
		return errors.New("could not apply the fleet settings on the worker")
	}
	return nil
}
