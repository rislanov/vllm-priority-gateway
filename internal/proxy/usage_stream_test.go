package proxy

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
)

const streamCounts = `{"input_tokens":12,"output_tokens":2}`

func dataFrame(payload string) string { return "data: " + payload + "\r\n\r\n" }

func checkStream(t *testing.T, stream string, want *domain.TokenUsage, warning bool) {
	t.Helper()
	data := []byte(stream)
	for _, read := range []string{"whole", "byte", "random"} {
		inspector := newUsageInspector("text/event-stream")
		rng := rand.New(rand.NewPCG(71, 99))
		for remaining := data; len(remaining) > 0; {
			n := len(remaining)
			switch read {
			case "byte":
				n = 1
			case "random":
				n = min(n, rng.IntN(233)+1)
			}
			inspector.Write(remaining[:n])
			remaining = remaining[n:]
			if cap(inspector.jsonCapture) > maxUsageCaptureSize {
				t.Fatalf("%s: capture capacity %d", read, cap(inspector.jsonCapture))
			}
		}
		for range 2 {
			got, format, failed := inspector.Result()
			if failed != warning || (failed && format != "sse") || (!failed && format != "") || (got == nil) != (want == nil) || (got != nil && !equalTokenUsage(*got, *want)) {
				t.Fatalf("%s: usage=%+v format=%q failed=%t, want %+v warning=%t", read, got, format, failed, want, warning)
			}
			inspector.Write([]byte("data: broken\n\n"))
		}
	}
}

func TestResponsesUsageAcrossLargeOutput(t *testing.T) {
	output := `"output":[{"text":"` + strings.Repeat(`𝄞\"usage\":{}`, 150000) + `"}]`
	usage := `"us\u0061ge":` + streamCounts
	kind := `"t\u0079pe":"response.\u0063ompleted"`
	for _, body := range []string{usage + "," + output, output + "," + usage} {
		response := `"res\u0070onse":{` + body + "}"
		for _, fields := range []string{kind + "," + response, response + "," + kind} {
			checkStream(t, dataFrame("{"+fields+"}"), &domain.TokenUsage{InputTokens: 12, OutputTokens: 2}, false)
		}
	}
}

func TestStreamCaptureLimit(t *testing.T) {
	const prefix = `{"input_tokens":12,"output_tokens":2,"pad":"`
	const suffix = `"}`
	valid := dataFrame(`{"usage":` + streamCounts + "}")
	want := &domain.TokenUsage{InputTokens: 12, OutputTokens: 2}
	for _, n := range []int{65535, 65536, 65537} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			value := prefix + strings.Repeat("x", n-len(prefix)-len(suffix)) + suffix
			frame := dataFrame(`{"usage":` + value + "}")
			if n <= maxUsageCaptureSize {
				checkStream(t, frame, want, false)
				return
			}
			checkStream(t, valid+frame, nil, true)
			checkStream(t, frame+valid, want, true)
			checkStream(t, strings.TrimSuffix(frame, "\r\n")+valid, nil, true)
		})
	}
}

func TestStreamCandidateAuthority(t *testing.T) {
	good := dataFrame(`{"usage":` + streamCounts + `}`)
	zero := dataFrame(`{"usage":{"prompt_tokens":0,"completion_tokens":0}}`)
	want := &domain.TokenUsage{InputTokens: 12, OutputTokens: 2}
	deep := dataFrame(strings.Repeat("[", maxJSONNestingDepth+1) + "0" + strings.Repeat("]", maxJSONNestingDepth+1))
	broken := dataFrame(`{"usage":` + streamCounts + `,"oops":}`)
	for _, tc := range []struct {
		name, wire string
		want       *domain.TokenUsage
		warning    bool
	}{
		{"sibling cannot supply missing counts", dataFrame(`{"type":"response.completed","response":{},"other":{"usage":` + streamCounts + `}}`), nil, true},
		{"sibling cannot replace counts", dataFrame(`{"type":"response.completed","response":{"usage":` + streamCounts + `},"other":{"usage":false}}`), want, false},
		{"initial BOM", "\ufeff" + good, want, false},
		{"multiline", ": comment\r\nevent: message\nid: 1\ndata:{\"usage\":\r\n: ignore\ndata: " + streamCounts + "}\n\ndata: [DONE]\r\n\r\n", want, false},
		{"split string", good + "data: {\"us\ndata: age\":" + streamCounts + "}\n\n", nil, true},
		{"null interim", good + dataFrame(`{"usage":null}`), want, false},
		{"top takes precedence", dataFrame(`{"type":"response.completed","usage":` + streamCounts + `,"response":{"usage":[]}}`), want, false},
		{"nested fallback", dataFrame(`{"response":{"usage":` + streamCounts + `},"usage":null,"type":"response.completed"}`), want, false},
		{"unrelated paths", dataFrame(`{"other":{"type":"response.completed","usage":` + streamCounts + `},"response":{"usage":` + streamCounts + `},"type":"response.completed.extra"}`), nil, false},
		{"missing final", good + dataFrame(`{"type":"response.completed","response":{}}`), nil, true},
		{"invalid nested", good + dataFrame(`{"type":"response.completed","response":{"usage":false}}`), nil, true},
		{"bad cache", dataFrame(`{"usage":{"input_tokens":12,"output_tokens":2,"input_tokens_details":{"cached_tokens":13}}}`), want, true},
		{"zero replaces previous", good + zero, &domain.TokenUsage{}, false},
		{"cumulative", good + zero + good, want, false},
		{"truncated framing", good + strings.TrimSuffix(zero, "\r\n"), nil, true},
		{"truncated JSON", good + "data: {\"usage\":", nil, true},
		{"invalid envelope", good + broken, nil, true},
		{"depth", good + deep, nil, true},
		{"depth recovery", deep + good, want, true},
		{"repeated failures", strings.Repeat(broken, 200) + good, want, true},
		{"no suffix recovery", good + "data: {!\n" + zero, nil, true},
		{"empty data", good + "data:\n\ndata:  \t\n\n", want, false},
		{"done at EOF", good + "data: [DONE]", want, false},
		{"done line at EOF", good + "data: [DONE]\n", want, false},
		{"partial done", good + "data: [DON", nil, true},
		{"done prefix", good + dataFrame("[DONE]x"), nil, true},
		{"large ignored fields", ":" + strings.Repeat("x", 200000) + "\nid: " + strings.Repeat("y", 200000) + "\n\n" + good, want, false},
	} {
		t.Run(tc.name, func(t *testing.T) { checkStream(t, tc.wire, tc.want, tc.warning) })
	}
}

func TestOrdinaryJSONUsageScopeAndEscapes(t *testing.T) {
	for _, tc := range []struct {
		payload string
		want    bool
	}{
		{`{"response":{"usage":` + streamCounts + `},"type":"response.completed"}`, false},
		{`{"us\u0061ge":` + streamCounts + `}`, true},
		{`{"us\\u0061ge":` + streamCounts + `}`, false},
	} {
		i := newUsageInspector("application/json")
		for j := range len(tc.payload) {
			i.Write([]byte(tc.payload[j : j+1]))
		}
		usage, format, failed := i.Result()
		if failed || format != "" || (usage != nil) != tc.want || usage != nil && (usage.InputTokens != 12 || usage.OutputTokens != 2) {
			t.Fatalf("payload=%s usage=%+v format=%q failed=%t", tc.payload, usage, format, failed)
		}
	}
}
