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

type mode string
type count int
type flag bool
type ptr *int

// custom writes its own JSON, so it keeps the schema of its kind
type custom int

func (c custom) MarshalJSON() ([]byte, error) { return []byte(fmt.Sprintf("%q", fmt.Sprint(int(c)))), nil }
func (c *custom) UnmarshalJSON(b []byte) error {
	_, err := fmt.Sscanf(string(b), "%q", new(string))
	return err
}

type inner struct {
	N *int `json:"n,omitempty" default:"4"`
}

func main() {
	log.SetOutput(io.Discard)
	try[struct { V *mode `json:"v,omitempty" enum:"a,b" default:"a"` }]("*named string, enum and default", "DEFAULT", `{"v":"c"}`)
	try[struct { V *count `json:"v,omitempty" enum:"1,2" default:"1"` }]("*named int, enum and default", "DEFAULT", `{"v":3}`)
	try[struct { V *count `json:"v,omitempty" default:"1"` }]("*named int, default", "DEFAULT", `{"v":3}`, "{}")
	try[struct { V *flag `json:"v,omitempty" default:"true"` }]("*named bool, default", "DEFAULT", "{}")
	try[struct { V ptr `json:"v,omitempty" default:"3"` }]("named pointer to int, default", "DEFAULT")
	try[struct { V **bool `json:"v,omitempty" default:"true"` }]("**bool, default", "DEFAULT")
	try[struct { V **string `json:"v,omitempty" default:"a"` }]("**string, default", "DEFAULT")
	try[struct { V **int `json:"v,omitempty" default:"none"` }]("**int, default none", "DEFAULT", `{"v":3}`)
	try[struct { V **int `json:"v,omitempty,string" default:"3"` }]("**int,string, default", "DEFAULT", `{"v":3}`)
	try[struct { V ***int `json:"v,omitempty" default:"3"` }]("***int, default", "DEFAULT")
	try[struct { V *time.Duration `json:"v,omitempty" default:"30s"` }]("*time.Duration, default 30s", "DEFAULT", `{"v":5}`)
	try[struct { V time.Duration `json:"v,omitempty" default:"30s"` }]("time.Duration, default 30s")
	try[struct { V *time.Duration `json:"v,omitempty" default:"1000"` }]("*time.Duration, default 1000", "DEFAULT")
	try[struct { V *uint `json:"v,omitempty" default:"-1"` }]("*uint, default -1", "DEFAULT", `{"v":5}`)
	try[struct { V *int8 `json:"v,omitempty" default:"300"` }]("*int8, default 300", "DEFAULT", `{"v":5}`)
	try[struct { V int8 `json:"v,omitempty" default:"300"` }]("int8, default 300", "DEFAULT")
	try[struct { V *bool `json:"v,omitempty" default:"yes"` }]("*bool, default yes", "DEFAULT", `{"v":true}`)
	try[struct { V *bool `json:"v,omitempty" default:"1"` }]("*bool, default 1", "DEFAULT")
	try[struct { V *int `json:"v,omitempty" default:"null"` }]("*int, default null", "{}", `{"v":5}`)
	try[struct { V *int `json:"v,omitempty" default:" 10"` }]("*int, default with a space", `{"v":5}`)
	try[struct { V *float64 `json:"v,omitempty" default:"1e999"` }]("*float64, default 1e999", `{"v":5}`)
	try[struct { V *float64 `json:"v,omitempty" default:"inf"` }]("*float64, default inf", `{"v":5}`)
	try[struct { V *float32 `json:"v,omitempty" default:"0.1"` }]("*float32, default", "DEFAULT")
	try[struct { V *float64 `json:"v,omitempty,string" default:"1.50"` }]("*float64,string, default 1.50", "DEFAULT")
	try[struct { V *bool `json:"v,omitempty,string" default:"T"` }]("*bool,string, default T", "DEFAULT")
	try[struct { V *custom `json:"v,omitempty" default:"5"` }]("*type with its own JSON, default", `{"v":5}`)
	try[struct { V *inner `json:"v,omitempty"` }]("*struct with a tagged *int", `{"v":{"n":4}}`, `{"v":{}}`)
	try[struct { V []inner `json:"v,omitempty"` }]("[]struct with a tagged *int", `{"v":[{"n":4}]}`)
	try[struct { V *inner `json:"v,omitempty" default:"{}"` }]("*struct, default {}", `{"v":{}}`)
	try[struct { V *map[string]int `json:"v,omitempty" default:"{}"` }]("*map, default {}", `{"v":{}}`)
	try[struct { V *int `json:"v,omitempty" enum:"1,2" default:"none"` }]("*int, enum and default none", `{"v":1}`)
	try[struct { V *int `json:"v,omitempty" enum:"1,2" default:"9"` }]("*int, default outside the enum", "DEFAULT")
}
