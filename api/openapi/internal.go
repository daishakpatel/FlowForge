package openapi

import (
	"bytes"
	"errors"
	"strings"

	"go.yaml.in/yaml/v3"
)

const (
	internalPrefix = "/internal/v1/"
	refPrefix      = "#/components/"
	internalHeader = "# Generated from flowforge.v1.yaml by openapi.Internal (task 06.02): do not edit.\n" +
		"# Regenerate with: go test ./api/openapi -update\n"
)

// Internal derives internal.v1.yaml, the contract of the read-only API for the AI tools
// (/internal/v1, task 06.02), from Spec: its paths, and only the components they reference.
// flowforge.v1.yaml stays the source of truth (00E §9).
func Internal() ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(Spec, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("openapi: spec is not a mapping")
	}
	root := doc.Content[0]
	out := &yaml.Node{Kind: yaml.MappingNode}
	var paths, components *yaml.Node
	for i := 0; i+1 < len(root.Content); i += 2 {
		k, v := root.Content[i], root.Content[i+1]
		switch k.Value {
		case "openapi", "servers", "security":
			out.Content = append(out.Content, k, v)
		case "info":
			out.Content = append(out.Content, k, internalInfo(v))
		case "paths":
			// Expanded first: an anchor may sit in a path left out, and refs must see through aliases.
			paths = expand(filter(v, func(p string) bool { return strings.HasPrefix(p, internalPrefix) }))
			out.Content = append(out.Content, k, paths)
		case "components":
			components = v
		}
	}
	if paths == nil || components == nil {
		return nil, errors.New("openapi: spec has no paths or components")
	}
	used := map[string]bool{} // "section/name"
	queue := refs(paths, nil)
	for len(queue) > 0 {
		ref := queue[0]
		queue = queue[1:]
		if used[ref] {
			continue
		}
		used[ref] = true
		section, name, _ := strings.Cut(ref, "/")
		if n := get(get(components, section), name); n != nil {
			queue = refs(n, queue)
		}
	}
	comps := &yaml.Node{Kind: yaml.MappingNode}
	for i := 0; i+1 < len(components.Content); i += 2 {
		section := components.Content[i].Value
		kept := filter(components.Content[i+1], func(name string) bool {
			return section == "securitySchemes" || used[section+"/"+name]
		})
		if len(kept.Content) > 0 {
			comps.Content = append(comps.Content, components.Content[i], kept)
		}
	}
	out.Content = append(out.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "components"}, comps)

	var buf bytes.Buffer
	buf.WriteString(internalHeader)
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(out); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// internalInfo is info with the internal API's title and description.
func internalInfo(info *yaml.Node) *yaml.Node {
	out := &yaml.Node{Kind: yaml.MappingNode}
	for i := 0; i+1 < len(info.Content); i += 2 {
		k, v := info.Content[i], info.Content[i+1]
		switch k.Value {
		case "title":
			v = &yaml.Node{Kind: yaml.ScalarNode, Value: "FlowForge internal read API"}
		case "description":
			v = &yaml.Node{Kind: yaml.ScalarNode, Style: yaml.LiteralStyle, Value: "Read-only API for the AI tools (task 06.02), for API keys of role ai-readonly.\n" +
				"Every response carries an evidence_ref that GET /internal/v1/evidence/{ref} resolves.\n" +
				"Generated from flowforge.v1.yaml, the source of truth; see docs/api/internal-read-api.md.\n"}
		}
		out.Content = append(out.Content, k, v)
	}
	return out
}

// filter is the mapping m with only the keys keep accepts, in order.
func filter(m *yaml.Node, keep func(string) bool) *yaml.Node {
	out := &yaml.Node{Kind: yaml.MappingNode, Style: m.Style}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if keep(m.Content[i].Value) {
			out.Content = append(out.Content, m.Content[i], m.Content[i+1])
		}
	}
	return out
}

// expand is a copy of n with every alias replaced by what it names, and no anchors.
func expand(n *yaml.Node) *yaml.Node {
	if n.Kind == yaml.AliasNode {
		return expand(n.Alias)
	}
	c := *n
	c.Anchor = ""
	c.Content = make([]*yaml.Node, len(n.Content))
	for i, k := range n.Content {
		c.Content[i] = expand(k)
	}
	return &c
}

// get is the value of key in mapping m, or nil.
func get(m *yaml.Node, key string) *yaml.Node {
	if m == nil {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// refs appends to acc the "section/name" of every local component $ref under n.
func refs(n *yaml.Node, acc []string) []string {
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if v := n.Content[i+1]; n.Content[i].Value == "$ref" && strings.HasPrefix(v.Value, refPrefix) {
				acc = append(acc, strings.TrimPrefix(v.Value, refPrefix))
			}
		}
	}
	for _, c := range n.Content {
		acc = refs(c, acc)
	}
	return acc
}
