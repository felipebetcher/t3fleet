package proxy

import "testing"

func TestFleetProvidersKeepsRealNamesAndCapabilities(t *testing.T) {
	d := &dispatcher{onDemand: &DispatchOnDemand{Agents: []DispatchAgent{
		{Driver: "claudeAgent", Models: []string{"claude-sonnet-5-5", "claude-unknown"}},
	}}}
	effort := map[string]any{"optionDescriptors": []any{map[string]any{"id": "effort"}}}
	snapshot := []any{
		map[string]any{"instanceId": "claudeAgent", "status": "error", "enabled": false, "models": []any{
			map[string]any{"slug": "claude-opus-5-5", "name": "Claude Opus 5.5", "isDefault": true},
			map[string]any{"slug": "claude-sonnet-5-5", "name": "Claude Sonnet 5.5", "capabilities": effort},
		}},
		map[string]any{"instanceId": "codex", "models": []any{}},
	}
	providers := d.fleetProviders(snapshot)
	if len(providers) != 1 {
		t.Fatalf("got %d providers, want only the declared agent", len(providers))
	}
	p := providers[0].(map[string]any)
	if p["status"] != "ready" || p["enabled"] != true {
		t.Fatalf("provider state = %v/%v, want ready/enabled", p["status"], p["enabled"])
	}
	models := p["models"].([]any)
	if len(models) != 2 {
		t.Fatalf("got %d models, want the 2 declared", len(models))
	}
	first := models[0].(map[string]any)
	if first["name"] != "Claude Sonnet 5.5" || first["capabilities"] == nil || first["isDefault"] != true {
		t.Fatalf("first model = %v, want the real Sonnet entry as default", first)
	}
	if second := models[1].(map[string]any); second["slug"] != "claude-unknown" || second["isDefault"] != false {
		t.Fatalf("second model = %v, want the synthetic fallback", second)
	}
	if cached := d.cachedProviders(); len(cached) != 1 {
		t.Fatalf("cachedProviders = %v, want the built catalog", cached)
	}
}

func TestFleetProvidersFallsBackWithoutSnapshot(t *testing.T) {
	d := &dispatcher{onDemand: &DispatchOnDemand{Agents: []DispatchAgent{
		{Driver: "claudeAgent", Models: []string{"claude-sonnet-5-5"}},
	}}}
	providers := d.fleetProviders(nil)
	model := providers[0].(map[string]any)["models"].([]any)[0].(map[string]any)
	if model["slug"] != "claude-sonnet-5-5" {
		t.Fatalf("fallback model = %v", model)
	}
	if d.providers != nil {
		t.Fatal("a synthetic catalog must not replace the cache")
	}
}
