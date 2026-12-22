package toolserver

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
)

type toolSnapshot struct {
	descriptors []ToolDescriptor
	byName      map[string]Tool
}

// ToolCatalog adapts a slice of MCP Tools to Catalog with atomic replacement
// for tools.changed refreshes.
type ToolCatalog struct {
	namespace       ToolNamespace
	defaultExposure string
	snap            atomic.Pointer[toolSnapshot]
}

// NewToolCatalog builds a ToolCatalog advertising tools under namespace.
func NewToolCatalog(namespace ToolNamespace, defaultExposure string, tools []Tool) *ToolCatalog {
	c := &ToolCatalog{
		namespace: ToolNamespace{
			Name:         namespace.Name,
			Aliases:      slices.Clone(namespace.Aliases),
			Description:  namespace.Description,
			Instructions: namespace.Instructions,
		},
		defaultExposure: defaultExposure,
	}
	c.Replace(tools)
	return c
}

// Replace atomically swaps the catalog's tool descriptors and handlers.
func (c *ToolCatalog) Replace(tools []Tool) {
	descriptors := make([]ToolDescriptor, 0, len(tools))
	byName := make(map[string]Tool, len(tools))
	for _, t := range tools {
		descriptors = append(descriptors, descriptorFromTool(t, c.defaultExposure))
		byName[t.Name] = t
	}
	c.snap.Store(&toolSnapshot{
		descriptors: descriptors,
		byName:      byName,
	})
}

func (c *ToolCatalog) Namespace() ToolNamespace {
	return ToolNamespace{
		Name:         c.namespace.Name,
		Aliases:      slices.Clone(c.namespace.Aliases),
		Description:  c.namespace.Description,
		Instructions: c.namespace.Instructions,
	}
}

func (c *ToolCatalog) Descriptors() []ToolDescriptor {
	snap := c.snap.Load()
	return slices.Clone(snap.descriptors)
}

func (c *ToolCatalog) HasTool(name string) bool {
	_, ok := c.snap.Load().byName[name]
	return ok
}

func (c *ToolCatalog) Call(ctx context.Context, name string, args json.RawMessage, callCtx ToolCallContext, progress func(ProgressUpdate)) CallOutcome {
	tool, ok := c.snap.Load().byName[name]
	if !ok {
		msg := fmt.Sprintf("unknown tool %q", name)
		return CallOutcome{
			IsError: true,
			Content: []ContentBlock{{Type: "text", Text: msg}},
			Error: &ToolError{
				Code:    "not_found",
				Message: msg,
			},
		}
	}
	runCtx := WithCallContext(ctx, callCtx)
	notify := func(msg string) {
		if msg == "" {
			return
		}
		progress(ProgressUpdate{
			Message: msg,
			Content: []ContentBlock{{Type: "text", Text: msg}},
		})
	}
	text, isErr := tool.Handler(runCtx, args, notify)
	if !isErr {
		return CallOutcome{
			IsError: false,
			Content: []ContentBlock{{Type: "text", Text: text}},
		}
	}
	msg := cmp.Or(strings.TrimSpace(text), "tool execution failed")
	return CallOutcome{
		IsError: true,
		Content: []ContentBlock{{Type: "text", Text: text}},
		Error: &ToolError{
			Code:    "tool_error",
			Message: msg,
		},
	}
}

func descriptorFromTool(t Tool, defaultExposure string) ToolDescriptor {
	desc := ToolDescriptor{
		Name:        t.Name,
		Description: t.Description,
		InputSchema: normalizeInputSchema(t.InputSchema),
		Annotations: parseAnnotations(t.Annotations),
		Exposure:    defaultExposure,
	}
	if len(t.Meta) > 0 {
		desc.Meta = maps.Clone(t.Meta)
	}
	return desc
}

func normalizeInputSchema(raw map[string]any) map[string]any {
	out := maps.Clone(raw)
	if out == nil {
		out = map[string]any{}
	}
	if _, ok := out["type"]; !ok {
		out["type"] = "object"
	}
	return out
}

func parseAnnotations(raw map[string]any) *ToolAnnotations {
	if len(raw) == 0 {
		return nil
	}
	var out ToolAnnotations
	var anySet bool
	if v, ok := boolAnnotation(raw, "read_only", "readOnlyHint"); ok {
		out.ReadOnly = &v
		anySet = true
	}
	if v, ok := boolAnnotation(raw, "destructive", "destructiveHint"); ok {
		out.Destructive = &v
		anySet = true
	}
	if v, ok := boolAnnotation(raw, "idempotent", "idempotentHint"); ok {
		out.Idempotent = &v
		anySet = true
	}
	if v, ok := boolAnnotation(raw, "open_world", "openWorldHint"); ok {
		out.OpenWorld = &v
		anySet = true
	}
	if !anySet {
		return nil
	}
	return &out
}

func boolAnnotation(raw map[string]any, keys ...string) (bool, bool) {
	for _, k := range keys {
		if v, ok := raw[k]; ok {
			if b, ok := v.(bool); ok {
				return b, true
			}
		}
	}
	return false, false
}
