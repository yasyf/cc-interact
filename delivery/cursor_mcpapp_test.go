package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/yasyf/cc-interact/channel"
)

func TestCursorMcpAppSinkEndToEndMCP(t *testing.T) {
	var interactions []AppInteraction
	sink := NewCursorMcpAppSink(CursorMcpAppConfig{
		ResourceURIPrefix: "ui://cc-present/board",
		ResourceName:      "cc-present board",
		ResourceDesc:      "Live interactive approval board",
		MaxEvents:         3,
		StateEnricher: func(_ context.Context, subjectID string, _ int64) (any, error) {
			return map[string]any{"board": subjectID, "revision": 2}, nil
		},
		Interact: func(_ context.Context, req AppInteraction) (AppInteractResult, error) {
			interactions = append(interactions, req)
			res := AppInteractResult{OK: true, Seq: 99}
			if req.Type == "submit" {
				res.PrefillMessage = "Submitted board " + req.SubjectID + " — drain outcomes and apply verdicts."
			}
			return res, nil
		},
	})

	if sink.Name() != CursorMcpAppSinkName {
		t.Fatalf("Name = %q, want %q", sink.Name(), CursorMcpAppSinkName)
	}
	if uri := sink.ResourceURI("sub-1"); uri != "ui://cc-present/board/sub-1" {
		t.Fatalf("ResourceURI = %q, want ui://cc-present/board/sub-1", uri)
	}
	meta := sink.AppToolMeta("sub-1")
	if meta["ui"].(map[string]any)["resourceUri"] != "ui://cc-present/board/sub-1" {
		t.Fatalf("AppToolMeta = %+v", meta)
	}

	n := &fakeNotifier{}
	sink.SetNotifier(n)

	// Deliver 4 events with MaxEvents=3 to verify bounded buffer & monotonic seq dedup.
	for _, ev := range []Event{
		{SubjectID: "sub-1", Seq: 1, Type: "card.added", Data: `{"type":"card.added","id":"c1"}`},
		{SubjectID: "sub-1", Seq: 2, Type: "card.added", Data: `{"type":"card.added","id":"c2"}`},
		{SubjectID: "sub-1", Seq: 2, Type: "card.added", Data: `{"type":"card.added","id":"dup"}`}, // duplicate seq ignored
		{SubjectID: "sub-1", Seq: 3, Type: "verdict", Data: `{"type":"verdict","id":"c1","ok":true}`},
		{SubjectID: "sub-1", Seq: 4, Type: "submit", Data: `{"type":"submit"}`},
	} {
		if err := sink.Deliver(context.Background(), ev); err != nil {
			t.Fatalf("Deliver seq %d: %v", ev.Seq, err)
		}
	}

	if len(n.calls) != 5 || n.calls[0].method != "notifications/resources/updated" || n.calls[0].params["uri"] != "ui://cc-present/board/sub-1" {
		t.Fatalf("resource updated notifications = %+v", n.calls)
	}

	// Wire into channel.Server as Cursor IDE MCP App server (OmitChannelCapability=true).
	srv := channel.NewServer(channel.ServerInfo{
		Name:                  "cc-present",
		Version:               "v1",
		OmitChannelCapability: true,
		ResourceTemplates:     []channel.ResourceTemplate{sink.ResourceTemplate()},
		ReadResource: sink.ReadResource(func(_ context.Context, subjectID string) (string, error) {
			return "<!doctype html><div data-subject=\"" + subjectID + "\"></div>", nil
		}),
	}, []channel.Tool{
		sink.StateTool("present_board_state"),
		sink.InteractTool("present_interact"),
	})

	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"resources/templates/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"ui://cc-present/board/sub-1"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"present_board_state","arguments":{"subject_id":"sub-1","since_seq":0}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"present_board_state","arguments":{"subject_id":"sub-1","since_seq":3}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"present_interact","arguments":{"subject_id":"sub-1","type":"submit","payload":{"approved":true}}}}`,
	}, "\n")
	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(in), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	replies := decodeMCPReplies(t, &out)

	// 1. initialize omits experimental.claude/channel and advertises resources.
	caps := replyForID(t, replies, 1)["result"].(map[string]any)["capabilities"].(map[string]any)
	if _, hasExp := caps["experimental"]; hasExp {
		t.Fatalf("capabilities must omit experimental: %+v", caps)
	}
	if _, hasRes := caps["resources"]; !hasRes {
		t.Fatalf("capabilities must advertise resources: %+v", caps)
	}

	// 2. tools/list has readOnlyHint on state tool and ui.visibility=["app"] on interact tool.
	tools := replyForID(t, replies, 2)["result"].(map[string]any)["tools"].([]any)
	stateTool := tools[0].(map[string]any)
	if stateTool["annotations"].(map[string]any)["readOnlyHint"] != true {
		t.Fatalf("state tool annotations = %+v, want readOnlyHint:true", stateTool["annotations"])
	}
	interactTool := tools[1].(map[string]any)
	vis := interactTool["_meta"].(map[string]any)["ui"].(map[string]any)["visibility"].([]any)
	if len(vis) != 1 || vis[0] != "app" {
		t.Fatalf("interact tool visibility = %+v, want [app]", vis)
	}

	// 3. resources/templates/list has MCPAppMIMEType.
	tpls := replyForID(t, replies, 3)["result"].(map[string]any)["resourceTemplates"].([]any)
	tpl := tpls[0].(map[string]any)
	if tpl["uriTemplate"] != "ui://cc-present/board/{subject_id}" || tpl["mimeType"] != channel.MCPAppMIMEType {
		t.Fatalf("resourceTemplate = %+v", tpl)
	}

	// 4. resources/read returns HTML bundle with text/html;profile=mcp-app.
	contents := replyForID(t, replies, 4)["result"].(map[string]any)["contents"].([]any)
	c0 := contents[0].(map[string]any)
	if c0["mimeType"] != channel.MCPAppMIMEType || !strings.Contains(c0["text"].(string), `data-subject="sub-1"`) {
		t.Fatalf("resources/read content = %+v", c0)
	}

	// 5. present_board_state with since_seq=0 returns capped 3 events (seq 2, 3, 4) + enriched state.
	snap0 := decodeToolTextJSON[AppStateSnapshot](t, replyForID(t, replies, 5))
	if snap0.Cursor != 4 || len(snap0.Events) != 3 || snap0.Events[0].Seq != 2 || snap0.Events[2].Seq != 4 {
		t.Fatalf("snapshot since_seq=0 = %+v, want cursor=4 events=[2,3,4]", snap0)
	}
	if snap0.ResourceURI != "ui://cc-present/board/sub-1" {
		t.Fatalf("snapshot resource_uri = %q", snap0.ResourceURI)
	}
	stateMap := snap0.State.(map[string]any)
	if stateMap["board"] != "sub-1" || stateMap["revision"].(float64) != 2 {
		t.Fatalf("enriched state = %+v", stateMap)
	}

	// 6. present_board_state with since_seq=3 returns only seq 4.
	snap3 := decodeToolTextJSON[AppStateSnapshot](t, replyForID(t, replies, 6))
	if len(snap3.Events) != 1 || snap3.Events[0].Seq != 4 || snap3.Events[0].Type != "submit" {
		t.Fatalf("snapshot since_seq=3 = %+v, want single submit event at seq 4", snap3)
	}

	// 7. present_interact dispatches to Interact and returns prefill_message.
	res := decodeToolTextJSON[AppInteractResult](t, replyForID(t, replies, 7))
	if !res.OK || res.Seq != 99 || !strings.Contains(res.PrefillMessage, "Submitted board sub-1") {
		t.Fatalf("interact result = %+v", res)
	}
	if len(interactions) != 1 || interactions[0].Type != "submit" || string(interactions[0].Payload) != `{"approved":true}` {
		t.Fatalf("recorded interactions = %+v", interactions)
	}
}

func TestCursorMcpAppSinkInteractErrors(t *testing.T) {
	sink := NewCursorMcpAppSink(CursorMcpAppConfig{})
	if _, err := sink.Interact(context.Background(), AppInteraction{SubjectID: "s", Type: "submit"}); !errors.Is(err, ErrInteractNotConfigured) {
		t.Fatalf("err = %v, want ErrInteractNotConfigured", err)
	}

	snap, err := sink.Snapshot(context.Background(), "unknown", 0)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(b), `"events":[]`) {
		t.Fatalf("empty snapshot JSON = %s, want non-null events array", string(b))
	}
}

func decodeMCPReplies(t *testing.T, out *bytes.Buffer) []map[string]any {
	t.Helper()
	dec := json.NewDecoder(out)
	var replies []map[string]any
	for {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			break
		}
		replies = append(replies, m)
	}
	return replies
}

func replyForID(t *testing.T, replies []map[string]any, id float64) map[string]any {
	t.Helper()
	for _, r := range replies {
		if rid, ok := r["id"].(float64); ok && rid == id {
			return r
		}
	}
	t.Fatalf("no reply with id %v in %+v", id, replies)
	return nil
}

func decodeToolTextJSON[T any](t *testing.T, reply map[string]any) T {
	t.Helper()
	res := reply["result"].(map[string]any)
	if isErr, _ := res["isError"].(bool); isErr {
		t.Fatalf("unexpected tool error: %+v", res)
	}
	text := res["content"].([]any)[0].(map[string]any)["text"].(string)
	var out T
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decode tool JSON %q: %v", text, err)
	}
	return out
}
