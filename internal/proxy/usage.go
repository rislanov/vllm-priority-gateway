package proxy

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"strconv"
	"strings"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
)

const (
	maxUsageCaptureSize = 64 << 10
	maxJSONNestingDepth = 256
)

type usageInspector struct {
	format, diagnostic string
	finalized          bool
	usage              *domain.TokenUsage
	document
	sse sseReader
}

// document is reset at each event boundary. Candidates remain provisional
// until the entire envelope validates, even when type follows response.
type document struct {
	validator           incrementalJSONValidator
	top, nested         candidate
	response, completed bool
	key                 string
	token               [2 + 6*len("response.completed")]byte
	tokenSize           int
	readingType         bool
	captureDepth        int
	jsonCapture         []byte
}

type candidate struct {
	usage      *domain.TokenUsage
	diagnostic string
}

func newUsageInspector(contentType string) *usageInspector {
	i := &usageInspector{}
	media, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return i
	}
	switch {
	case media == "text/event-stream":
		i.format = "sse"
	case media == "application/json" || strings.HasSuffix(media, "+json"):
		i.format = "json"
	}
	return i
}

func (i *usageInspector) Write(data []byte) {
	if i == nil || i.finalized {
		return
	}
	switch i.format {
	case "json":
		for _, b := range data {
			i.document.feed(b, false)
		}
	case "sse":
		for _, b := range data {
			i.feedSSE(b)
		}
	}
}

func (i *usageInspector) Result() (*domain.TokenUsage, string, bool) {
	if i == nil {
		return nil, "", false
	}
	if !i.finalized {
		i.finalized = true
		switch i.format {
		case "json":
			i.finishDocument()
		case "sse":
			if i.sse.hasPayload() {
				i.usage = nil
				i.diagnostic = "truncated_event"
			}
		}
	}
	if i.diagnostic != "" {
		return i.usage, i.format, true
	}
	return i.usage, "", false
}

func (i *usageInspector) finishDocument() {
	if !i.validator.eof() {
		i.usage = nil
		i.diagnostic = "invalid_json"
		return
	}
	selected := i.top
	if selected == (candidate{}) && i.completed {
		selected = i.nested
		if selected == (candidate{}) {
			selected.diagnostic = "invalid_usage"
		}
	}
	if selected != (candidate{}) {
		i.usage = selected.usage
		if selected.diagnostic != "" {
			i.diagnostic = selected.diagnostic
		}
	}
}

func (d *document) feed(b byte, sse bool) {
	v := &d.validator
	if v.failed {
		return
	}
	if d.tokenSize > 0 {
		d.feedToken(b)
	} else if d.captureDepth == 0 && (v.depth == 1 || d.response && v.depth == 2) {
		d.inspectField(b, sse)
	}
	op := v.stepByte(b)
	if op == jsonScanEndObject && v.depth == 1 {
		d.response = false
	}
	if d.captureDepth == 0 {
		return
	}
	target := d.destination(d.captureDepth)
	if len(d.jsonCapture) == maxUsageCaptureSize {
		target.diagnostic = "usage_too_large"
	} else {
		if len(d.jsonCapture) == cap(d.jsonCapture) {
			buf := make([]byte, len(d.jsonCapture), min(maxUsageCaptureSize, max(256, 2*len(d.jsonCapture))))
			copy(buf, d.jsonCapture)
			d.jsonCapture = buf
		}
		d.jsonCapture = append(d.jsonCapture, b)
	}
	if op == jsonScanEndObject && v.depth == d.captureDepth {
		if target.diagnostic == "" {
			value, _ := decodeJSONValue(d.jsonCapture)
			usage, valid, warning := normalizeTokenUsage(value)
			target.usage = usage
			if !valid || warning {
				target.diagnostic = "invalid_usage"
			}
		}
		d.captureDepth = 0
		d.jsonCapture = d.jsonCapture[:0]
	}
}

func (d *document) inspectField(b byte, sse bool) {
	v := &d.validator
	switch v.state {
	case jsonStateBeginStringOrEmpty, jsonStateBeginString:
		if b == '"' {
			d.key = ""
			d.startToken(false)
		}
	case jsonStateBeginValue:
		if isJSONWhitespace(b) || v.stack[v.depth-1] != jsonParseObjectValue {
			return
		}
		key := d.key
		d.key = ""
		switch {
		case key == "usage":
			target := d.destination(v.depth)
			*target = candidate{}
			if b == '{' {
				d.captureDepth = v.depth
			} else if !(sse && v.depth == 1 && b == 'n') {
				target.diagnostic = "invalid_usage"
			}
		case sse && v.depth == 1 && key == "response":
			d.response = b == '{'
			d.nested = candidate{}
		case sse && v.depth == 1 && key == "type":
			d.completed = false
			if b == '"' {
				d.startToken(true)
			}
		}
	}
}

// Only keys on the two relevant paths and the type string need decoding.
// The longest match fits even if every ASCII character is a Unicode escape.
func (d *document) feedToken(b byte) {
	if d.tokenSize == len(d.token) {
		d.tokenSize = 0
		return
	}
	d.token[d.tokenSize] = b
	d.tokenSize++
	if b != '"' || d.validator.state != jsonStateInString {
		return
	}
	raw := d.token[:d.tokenSize]
	d.tokenSize = 0
	var value string
	if bytes.IndexByte(raw, '\\') >= 0 {
		_ = json.Unmarshal(raw, &value)
	} else {
		value = string(raw[1 : len(raw)-1])
	}
	if d.readingType {
		d.completed = value == "response.completed"
	} else {
		d.key = value
	}
}

func (d *document) startToken(isType bool) {
	d.readingType = isType
	d.token[0] = '"'
	d.tokenSize = 1
}

func (d *document) destination(depth int) *candidate {
	if depth == 1 {
		return &d.top
	}
	return &d.nested
}

// Match only the field prefix. Ignored fields and arbitrary data lines
// never accumulate. A broken JSON document stays failed until a blank line.
type sseReader struct {
	bom             int
	line            int
	hasData, skipLF bool
	done            int
}

const (
	dataField   = len("data")
	ignoredLine = -1
	afterColon  = 5
	inData      = 6
)

// A zero match length means only whitespace has arrived. Neither a
// keepalive nor a complete terminator can supersede reported usage.
func (s *sseReader) hasPayload() bool {
	return s.done != 0 && s.done != len("[DONE]")
}

func (i *usageInspector) feedSSE(b byte) {
	s := &i.sse
	const bom = "\xef\xbb\xbf"
	if s.bom < len(bom) {
		if b == bom[s.bom] {
			s.bom++
			return
		}
		if s.bom > 0 {
			s.line = ignoredLine
		}
		s.bom = len(bom)
	}
	if s.skipLF {
		s.skipLF = false
		if b == '\n' {
			return
		}
	}
	if b == '\r' || b == '\n' {
		s.skipLF = b == '\r'
		switch s.line {
		case dataField:
			i.startData()
		case 0:
			if s.hasData {
				if s.hasPayload() {
					i.finishDocument()
				}
				i.document = document{jsonCapture: i.jsonCapture[:0]}
				s.hasData = false
				s.done = 0
			}
		}
		s.line = 0
		return
	}
	switch s.line {
	case ignoredLine:
		return
	case afterColon:
		s.line = inData
		if b == ' ' {
			return
		}
	case inData:
	case dataField:
		if b == ':' {
			i.startData()
			s.line = afterColon
		} else {
			s.line = ignoredLine
		}
		return
	default:
		if b == "data"[s.line] {
			s.line++
		} else {
			s.line = ignoredLine
		}
		return
	}
	i.feedData(b)
}

func (i *usageInspector) startData() {
	if i.sse.hasData {
		i.feedData('\n')
	}
	i.sse.hasData = true
}

func (i *usageInspector) feedData(b byte) {
	const marker = "[DONE]"
	n := i.sse.done
	if n >= 0 {
		switch {
		case (n == 0 || n == len(marker)) && isJSONWhitespace(b):
		case n < len(marker) && b == marker[n]:
			i.sse.done++
		default:
			i.sse.done = -1
		}
	}
	i.document.feed(b, true)
}
func decodeJSONValue(data []byte) (any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, false
	}
	var extra any
	return value, decoder.Decode(&extra) == io.EOF
}
func normalizeTokenUsage(value any) (*domain.TokenUsage, bool, bool) {
	object, ok := value.(map[string]any)
	if !ok {
		return nil, false, true
	}
	inputKey, outputKey, detailsKey := "", "", ""
	if _, promptPresent := object["prompt_tokens"]; promptPresent {
		inputKey, outputKey, detailsKey = "prompt_tokens", "completion_tokens", "prompt_tokens_details"
	} else if _, completionPresent := object["completion_tokens"]; completionPresent {
		inputKey, outputKey, detailsKey = "prompt_tokens", "completion_tokens", "prompt_tokens_details"
	} else if _, inputPresent := object["input_tokens"]; inputPresent {
		inputKey, outputKey, detailsKey = "input_tokens", "output_tokens", "input_tokens_details"
	} else if _, outputPresent := object["output_tokens"]; outputPresent {
		inputKey, outputKey, detailsKey = "input_tokens", "output_tokens", "input_tokens_details"
	} else {
		return nil, false, true
	}

	input, inputValid := parseTokenCount(object[inputKey])
	output, outputValid := parseTokenCount(object[outputKey])
	if !inputValid || !outputValid {
		return nil, false, true
	}
	usage := &domain.TokenUsage{InputTokens: input, OutputTokens: output}
	detailsValue, detailsPresent := object[detailsKey]
	if !detailsPresent || detailsValue == nil {
		return usage, true, false
	}
	details, ok := detailsValue.(map[string]any)
	if !ok {
		return usage, true, true
	}
	cacheValue, cachePresent := details["cached_tokens"]
	if !cachePresent || cacheValue == nil {
		return usage, true, false
	}
	cache, cacheValid := parseTokenCount(cacheValue)
	if !cacheValid || cache > input {
		return usage, true, true
	}
	usage.CacheReadTokens = &cache
	return usage, true, false
}

func parseTokenCount(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	parsed, err := strconv.ParseInt(number.String(), 10, 64)
	return parsed, err == nil && parsed >= 0
}

func isJSONWhitespace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\r' || value == '\n'
}
