package protocol

import (
	"encoding/json"
	"testing"
)

type pointerEnumRequest struct {
	Status *string  `json:"status,omitempty" enum:"open,closed"`
	Limit  *int     `json:"limit,omitempty" enum:"10,20"`
	Size   *uint8   `json:"size,omitempty" enum:"1,2"`
	Ratio  *float64 `json:"ratio,omitempty" enum:"0.5,1"`
	Level  *int     `json:"level,omitempty,string" enum:"1,2"`
	Nested **string `json:"nested,omitempty" enum:"a,b"`
}

type pointerDefaultRequest struct {
	Status *string   `json:"status,omitempty" default:"open"`
	Limit  *int      `json:"limit,omitempty" default:"10"`
	Size   *uint8    `json:"size,omitempty" default:"1"`
	Ratio  *float64  `json:"ratio,omitempty" default:"0.5"`
	Exact  *bool     `json:"exact,omitempty" default:"true"`
	Level  *int      `json:"level,omitempty,string" default:"2"`
	Nested **int     `json:"nested,omitempty" default:"3"`
	None   *int      `json:"none,omitempty" default:"none"`
	NaN    *float64  `json:"nan,omitempty" default:"nan"`
	Tags   *[]string `json:"tags,omitempty" default:"[\"a\"]"`
}

// An optional argument is often a pointer. Its enum and default tags are read as
// those of the type it points to.
func TestNewToolPointerFieldTags(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  any
		want map[string]string
	}{
		{"enum", pointerEnumRequest{}, map[string]string{
			"status": `{"type":"string","enum":["open","closed"]}`,
			"limit":  `{"type":"integer","enum":[10,20]}`,
			"size":   `{"type":"integer","enum":[1,2]}`,
			"ratio":  `{"type":"number","enum":[0.5,1]}`,
			"level":  `{"type":"string","enum":["1","2"]}`,
			"nested": `{"type":"string","enum":["a","b"]}`,
		}},
		{"default", pointerDefaultRequest{}, map[string]string{
			"status": `{"type":"string","default":"open"}`,
			"limit":  `{"type":"integer","default":10}`,
			"size":   `{"type":"integer","default":1}`,
			"ratio":  `{"type":"number","default":0.5}`,
			"exact":  `{"type":"boolean","default":true}`,
			"level":  `{"type":"string","default":"2"}`,
			"nested": `{"type":"integer","default":3}`,
			"none":   `{"type":"integer","default":"none"}`,
			"nan":    `{"type":"number","default":"nan"}`,
			"tags":   `{"type":"array","items":{"type":"string"},"default":"[\"a\"]"}`,
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tool, err := NewTool(tt.name, "", tt.req)
			if err != nil {
				t.Fatalf("NewTool() error = %v", err)
			}
			for name, want := range tt.want {
				got, err := json.Marshal(tool.InputSchema.Properties[name])
				if err != nil {
					t.Fatalf("json.Marshal() error = %v", err)
				}
				if string(got) != want {
					t.Errorf("property %q = %s, want %s", name, got, want)
				}
			}
		})
	}
}

// A client can send an advertised default or enum value back as it is.
func TestVerifyAndUnmarshalPointerFieldTags(t *testing.T) {
	tool, err := NewTool("default", "", pointerDefaultRequest{})
	if err != nil {
		t.Fatalf("NewTool() error = %v", err)
	}
	args := make(map[string]any)
	for _, name := range []string{"status", "limit", "size", "ratio", "exact", "level", "nested"} {
		args[name] = tool.InputSchema.Properties[name].Default
	}
	data, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	var req pointerDefaultRequest
	if err := VerifyAndUnmarshal(data, &req); err != nil {
		t.Fatalf("VerifyAndUnmarshal(%s) error = %v", data, err)
	}
	if *req.Limit != 10 || !*req.Exact || *req.Level != 2 {
		t.Errorf("VerifyAndUnmarshal(%s) = limit %d, exact %t, level %d", data, *req.Limit, *req.Exact, *req.Level)
	}

	if _, err := NewTool("enum", "", pointerEnumRequest{}); err != nil {
		t.Fatalf("NewTool() error = %v", err)
	}
	for args, want := range map[string]bool{
		`{}`:                   true,
		`{"status":"open"}`:    true,
		`{"status":"other"}`:   false,
		`{"limit":20}`:         true,
		`{"limit":30}`:         false,
		`{"level":"2"}`:        true,
		`{"level":"3"}`:        false,
		`{"nested":"a"}`:       true,
		`{"nested":"other"}`:   false,
		`{"ratio":1,"size":2}`: true,
	} {
		if err := VerifyAndUnmarshal([]byte(args), &pointerEnumRequest{}); (err == nil) != want {
			t.Errorf("VerifyAndUnmarshal(%s) error = %v, want accepted = %t", args, err, want)
		}
	}
}
