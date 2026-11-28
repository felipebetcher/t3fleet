package proxy

import "maps"

// fleetProviders builds the catalog Desktop shows for the fleet from the
// controller's real provider snapshot: it keeps the declared agents and their
// declared models, in configuration order, with T3's display names and
// capabilities (such as reasoning effort). The controller runs the same T3
// version as the workers, so its catalog describes what the workers run.
// Anything the snapshot lacks falls back to the minimal synthetic entry, and
// workers still check installation and credentials at launch.
func (d *dispatcher) fleetProviders(snapshot any) []any {
	real := map[string]map[string]any{}
	if list, ok := snapshot.([]any); ok {
		for _, item := range list {
			if p, ok := item.(map[string]any); ok {
				if id, _ := p["instanceId"].(string); id != "" {
					real[id] = p
				}
			}
		}
	}
	synthetic := map[string]map[string]any{}
	for _, item := range d.demandProviders() {
		p := item.(map[string]any)
		synthetic[p["instanceId"].(string)] = p
	}
	var providers []any
	usedReal := false
	for _, agent := range d.onDemand.agents() {
		fallback := synthetic[agent.Driver]
		source, ok := real[agent.Driver]
		if !ok {
			providers = append(providers, fallback)
			continue
		}
		usedReal = true
		models := map[string]map[string]any{}
		if list, ok := source["models"].([]any); ok {
			for _, item := range list {
				if m, ok := item.(map[string]any); ok {
					if slug, _ := m["slug"].(string); slug != "" {
						models[slug] = m
					}
				}
			}
		}
		fallbackModels, _ := fallback["models"].([]any)
		filtered := make([]any, 0, len(agent.Models))
		for i, slug := range agent.Models {
			model, ok := models[slug]
			if !ok {
				filtered = append(filtered, fallbackModels[i])
				continue
			}
			model = maps.Clone(model)
			model["isDefault"] = i == 0
			filtered = append(filtered, model)
		}
		provider := maps.Clone(source)
		provider["models"] = filtered
		// Workers run the agent; the controller's own install or sign-in
		// state says nothing about them.
		provider["enabled"], provider["installed"], provider["status"] = true, true, "ready"
		providers = append(providers, provider)
	}
	if usedReal {
		d.providersMu.Lock()
		d.providers = providers
		d.providersMu.Unlock()
	}
	return providers
}

// cachedProviders returns the last catalog built from the controller's
// snapshot, or the synthetic one before any snapshot was seen.
func (d *dispatcher) cachedProviders() []any {
	d.providersMu.Lock()
	defer d.providersMu.Unlock()
	if d.providers != nil {
		return d.providers
	}
	return d.demandProviders()
}
