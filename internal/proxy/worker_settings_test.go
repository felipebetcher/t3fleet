package proxy

import (
	"reflect"
	"testing"
)

func TestSettingsPatchCopiesOnlyChangedUserSettings(t *testing.T) {
	controller := map[string]any{
		"branchNamingMode":          "semantic",
		"idleCompaction":            "onReturn",
		"linkedEnvironmentsEnabled": true,
		"environmentIcon":           "cloud",
		"providerInstances":         map[string]any{"claudeAgent": map[string]any{"enabled": true}},
	}
	worker := map[string]any{
		"branchNamingMode":          "static",
		"idleCompaction":            "onReturn",
		"linkedEnvironmentsEnabled": false,
		"providerInstances":         map[string]any{},
	}
	got := settingsPatch(controller, worker)
	want := map[string]any{"branchNamingMode": "semantic"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("settingsPatch = %v, want %v", got, want)
	}
}

func TestSettingsPatchIsEmptyWhenWorkerMatches(t *testing.T) {
	settings := map[string]any{"branchNamingMode": "semantic", "environmentIcon": "cloud"}
	if got := settingsPatch(settings, map[string]any{"branchNamingMode": "semantic"}); len(got) != 0 {
		t.Fatalf("settingsPatch = %v, want empty", got)
	}
}
