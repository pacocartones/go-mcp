package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http/httptest"
	"time"

	"github.com/ThinkInAIXYZ/go-mcp/client"
	"github.com/ThinkInAIXYZ/go-mcp/protocol"
	"github.com/ThinkInAIXYZ/go-mcp/server"
	"github.com/ThinkInAIXYZ/go-mcp/transport"
)

type level int

func (l level) MarshalText() ([]byte, error) { return []byte(fmt.Sprint(int(l))), nil }
func (l *level) UnmarshalText(b []byte) error {
	_, err := fmt.Sscan(string(b), (*int)(l))
	return err
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// try registers one tool in a real server, lists it over HTTP, and calls it with each args.
// "DEFAULT" sends the advertised default back.
func try[T any](name string, args ...string) {
	var req T
	tool, err := protocol.NewTool("t", "", req)
	if err != nil {
		// the same labels on both sides, so that each row has its pair
		fmt.Printf("%s: tools/list\tno tool, NewTool error: %v\n", name, err)
		for _, a := range args {
			if a == "DEFAULT" {
				a = "the advertised default"
			}
			fmt.Printf("%s: call with %s\tno tool\n", name, a)
		}
		return
	}
	tr, h, err := transport.NewStreamableHTTPServerTransportAndHandler()
	must(err)
	srv, err := server.NewServer(tr)
	must(err)
	srv.RegisterTool(tool, func(_ context.Context, r *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		var v T
		if err := protocol.VerifyAndUnmarshal(r.RawArguments, &v); err != nil {
			return nil, err
		}
		out, _ := json.Marshal(v)
		return &protocol.CallToolResult{Content: []protocol.Content{&protocol.TextContent{Type: "text", Text: string(out)}}}, nil
	})
	ts := httptest.NewServer(h.HandleMCP())
	ct, err := transport.NewStreamableHTTPClientTransport(ts.URL)
	must(err)
	c, err := client.NewClient(ct)
	must(err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	list, err := c.ListTools(ctx)
	if err != nil {
		fmt.Printf("%s: tools/list\terror: %.60s\n", name, err)
		return
	}
	prop := list.Tools[0].InputSchema.Properties["v"]
	b, _ := json.Marshal(prop)
	fmt.Printf("%s: tools/list\t%s\n", name, b)
	for _, a := range args {
		label := a
		if a == "DEFAULT" {
			d, _ := json.Marshal(prop.Default)
			a, label = `{"v":`+string(d)+`}`, "the advertised default"
		}
		res, err := c.CallTool(ctx, protocol.NewCallToolRequestWithRawArguments("t", json.RawMessage(a)))
		switch {
		case err != nil:
			fmt.Printf("%s: call with %s\terror: %.90s\n", name, label, err)
		case res.IsError:
			fmt.Printf("%s: call with %s\ttool error: %s\n", name, label, res.Content[0].(*protocol.TextContent).Text)
		default:
			fmt.Printf("%s: call with %s\t%s\n", name, label, res.Content[0].(*protocol.TextContent).Text)
		}
	}
}

func main() {
	log.SetOutput(io.Discard)
	try[struct { V int `json:"v,omitempty" enum:"1,2" default:"1"` }]("int, enum and default", "{}", "DEFAULT", `{"v":2}`, `{"v":3}`)
	try[struct { V string `json:"v,omitempty" enum:"a,b" default:"a"` }]("string, enum and default", "DEFAULT", `{"v":"c"}`)
	try[struct { V int `json:"v,omitempty" default:"none"` }]("int, default none")
	try[struct { V []string `json:"v,omitempty" default:"[\"a\"]"` }]("[]string, default", `{"v":["a"]}`)
	try[struct { V []string `json:"v,omitempty" enum:"a,b"` }]("[]string, enum")
	try[struct { V int `json:"v,omitempty,string" default:"7"` }]("int,string, default", "DEFAULT")
	try[struct { V float64 `json:"v,omitempty" default:"nan"` }]("float64, default nan")
	try[struct { V *int `json:"v,omitempty"` }]("*int, no tags", "{}", `{"v":5}`, `{"v":null}`)
	try[struct { V *string `json:"v,omitempty" default:"a"` }]("*string, default", "DEFAULT", "{}")
	try[struct { V *string `json:"v,omitempty" enum:"a,b"` }]("*string, enum", "{}", `{"v":"a"}`, `{"v":"c"}`, `{"v":null}`)
	try[struct { V *string `json:"v" enum:"a,b" default:"b"` }]("*string required, enum and default", "DEFAULT", "{}")
	try[struct { V *int `json:"v,omitempty" default:"10"` }]("*int, default", "DEFAULT", "{}", `{"v":5}`)
	try[struct { V *int `json:"v,omitempty" default:"0"` }]("*int, default 0", "DEFAULT")
	try[struct { V *int `json:"v,omitempty" enum:"1,2"` }]("*int, enum", `{"v":2}`, `{"v":3}`)
	try[struct { V *uint64 `json:"v,omitempty" default:"18446744073709551615"` }]("*uint64, largest default", `{"v":18446744073709551615}`)
	try[struct { V *float64 `json:"v,omitempty" default:"0.5"` }]("*float64, default", "DEFAULT")
	try[struct { V *bool `json:"v,omitempty" default:"true"` }]("*bool, default true", "DEFAULT")
	try[struct { V *bool `json:"v,omitempty" default:"false"` }]("*bool, default false", "DEFAULT")
	try[struct { V *int `json:"v,omitempty" default:"none"` }]("*int, default none", "{}", `{"v":5}`, "DEFAULT")
	try[struct { V *int `json:"v,omitempty" default:"1.5"` }]("*int, default 1.5", `{"v":5}`)
	try[struct { V *float64 `json:"v,omitempty" default:"nan"` }]("*float64, default nan", `{"v":0.5}`)
	try[struct { V *float64 `json:"v,omitempty" enum:"nan"` }]("*float64, enum nan")
	try[struct { V *int `json:"v,omitempty" enum:"1,x"` }]("*int, enum 1,x")
	try[struct { V *bool `json:"v,omitempty" enum:"true"` }]("*bool, enum true", `{"v":true}`, `{"v":false}`)
	try[struct { V bool `json:"v,omitempty" enum:"true"` }]("bool, enum true", `{"v":false}`)
	try[struct { V *level `json:"v,omitempty,string" default:"1"` }]("*text type,string, default", "DEFAULT")
	try[struct { V *int `json:"v,omitempty" default:"007"` }]("*int, default 007", "DEFAULT")
	try[struct { V *int `json:"v,omitempty,string" enum:"1,2" default:"2"` }]("*int,string, enum and default", "DEFAULT", `{"v":"3"}`)
	try[struct { V *int `json:"v,omitempty,string" default:"none"` }]("*int,string, default none", `{"v":"5"}`, "DEFAULT")
	try[struct { V *string `json:"v,omitempty,string" default:"a"` }]("*string,string, default", "DEFAULT")
	try[struct { V *level `json:"v,omitempty" enum:"1,2" default:"1"` }]("*text type, enum and default", "DEFAULT", `{"v":"3"}`)
	try[struct { V *time.Time `json:"v,omitempty" default:"2026-12-25T00:00:00Z"` }]("*time.Time, default", "DEFAULT")
	try[struct { V *[]string `json:"v,omitempty" default:"[\"a\"]"` }]("*[]string, default", `{"v":["a"]}`)
	try[struct { V *[]string `json:"v,omitempty" enum:"a,b"` }]("*[]string, enum")
	try[struct { V **int `json:"v,omitempty" enum:"1,2" default:"1"` }]("**int, enum and default", "DEFAULT")
}
