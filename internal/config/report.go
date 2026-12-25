package config

import (
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
)

// unreportedKeys are defaults-table keys the report leaves out: addresses
// of this host. Keys that can hold secrets (DSNs, file paths, the primary's
// address) have no default, so they aren't in the table at all.
var unreportedKeys = map[string]bool{"listen": true, "admin_listen": true}

// ReportSettings returns the run's effective value of every key in the
// defaults table except unreportedKeys, written as YAML scalars, or in flow
// style for lists.
func (c Config) ReportSettings() (map[string]string, error) {
	var document yaml.Node
	encoded, err := yaml.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := yaml.Unmarshal(encoded, &document); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	settings := map[string]string{}
	for _, entry := range Defaults {
		if unreportedKeys[entry.Key] {
			continue
		}
		node := lookupPath(document.Content[0], strings.Split(entry.Key, "."))
		if node == nil {
			return nil, fmt.Errorf("config: %s has no field", entry.Key)
		}
		settings[entry.Key], err = renderNode(node)
		if err != nil {
			return nil, err
		}
	}
	return settings, nil
}

func lookupPath(node *yaml.Node, path []string) *yaml.Node {
	for _, part := range path {
		if node.Kind != yaml.MappingNode {
			return nil
		}
		var next *yaml.Node
		for i := 0; i+1 < len(node.Content); i += 2 {
			if node.Content[i].Value == part {
				next = node.Content[i+1]
				break
			}
		}
		if next == nil {
			return nil
		}
		node = next
	}
	return node
}

func renderNode(node *yaml.Node) (string, error) {
	if node.Kind == yaml.ScalarNode {
		return node.Value, nil
	}
	node.Style = yaml.FlowStyle
	for _, child := range node.Content {
		child.Style |= yaml.FlowStyle
	}
	encoded, err := yaml.Marshal(node)
	if err != nil {
		return "", fmt.Errorf("config: %w", err)
	}
	return strings.TrimSpace(string(encoded)), nil
}
