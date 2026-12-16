package httpapi_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
)

// Run with LLMGW_TEST_OPENAI_PYTHON=1 uv run --with openai==3.69.1 go test -count=1 ./internal/httpapi -run TestOpenAIPythonStreamNone
func TestOpenAIPythonStreamNone(t *testing.T) {
	if os.Getenv("LLMGW_TEST_OPENAI_PYTHON") != "1" {
		t.Skip("requires the official OpenAI Python SDK")
	}
	raw, key := testKey(t)
	f := &capturingForwarder{}
	h, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: f})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
		upstream := f.Request()
		var body map[string]json.RawMessage
		if err := json.Unmarshal(upstream.Body, &body); err != nil {
			t.Errorf("%s: decode upstream request: %v", r.URL.Path, err)
			return
		}
		if upstream.Path != r.URL.Path || upstream.Streaming || string(body["stream"]) != "false" {
			t.Errorf("%s: forwarded path=%s streaming=%t stream=%s", r.URL.Path, upstream.Path, upstream.Streaming, body["stream"])
		}
	}))
	defer server.Close()

	// The fixture returns a minimal JSON body. Only the HTTP contract is relevant.
	cmd := exec.CommandContext(t.Context(), "python3", "-c", `
import json
import sys
from openai import OpenAI

with OpenAI(base_url=sys.argv[1], api_key=sys.argv[2], max_retries=0, timeout=5) as client:
    args = dict(model="public-model", stream=None)
    for create, data in (
        (client.chat.completions.with_raw_response.create, {"messages": [{"role": "user", "content": "hi"}]}),
        (client.completions.with_raw_response.create, {"prompt": "hi"}),
        (client.responses.with_raw_response.create, {"input": "hi"}),
    ):
        result = create(**args, **data)
        if json.loads(result.http_response.request.content)["stream"] is not None:
            raise AssertionError("SDK did not send stream: null")
`, server.URL+"/v1", raw)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("OpenAI Python SDK: %v\n%s", err, out)
	}
}
