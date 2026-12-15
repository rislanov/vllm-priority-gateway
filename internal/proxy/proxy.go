package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
)

type Target struct {
	Backend        domain.Backend
	UpstreamAPIKey string
	Complete       func(domain.InferenceOutcome)
}

type AlternateSelector func(exclude map[int64]struct{}) (Target, error)

type Request struct {
	retryObserver   HeaderObserver
	Streaming       bool
	Method          string
	Path            string
	Headers         http.Header
	Body            []byte
	RequestID       string
	Priority        int
	Target          Target
	SelectAlternate AlternateSelector
}

type Result struct {
	headerTimeout     bool
	BackendID         int64
	Status            int
	BytesSent         int64
	FirstByte         time.Duration
	RetryCount        int
	ResponseStarted   bool
	Cancelled         bool
	Usage             *domain.TokenUsage
	UsageParseFailure string
	UsageDiagnostic   string
	UpstreamFailure   string
	Err               error
}

type Proxy struct {
	client                       *http.Client
	responseHeaderTimeoutRetries int
}

type responseCopier struct {
	ctx        context.Context
	downstream http.ResponseWriter
	response   *http.Response
	inspector  *usageInspector
	started    time.Time
	result     *Result
}

func New(client *http.Client) *Proxy {
	return NewWithResponseHeaderTimeoutRetries(client, 1)
}

func NewWithResponseHeaderTimeoutRetries(client *http.Client, retries int) *Proxy {
	if client == nil {
		client = http.DefaultClient
	}
	noRedirects := *client
	noRedirects.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Proxy{client: &noRedirects, responseHeaderTimeoutRetries: retries}
}

func (p *Proxy) Forward(ctx context.Context, downstream http.ResponseWriter, request Request) Result {
	return p.forward(ctx, downstream, request, nil)
}

type HeaderObserver interface {
	HeaderTimeout(streaming bool)
	HeaderRetry(streaming bool)
}

type Inference struct {
	Streaming, NonStreaming *Proxy
	Observer                HeaderObserver
}

func (i Inference) Forward(ctx context.Context, w http.ResponseWriter, r Request) Result {
	p := i.NonStreaming
	if r.Streaming {
		p = i.Streaming
	}
	return p.forward(ctx, w, r, i.Observer)
}

func (p *Proxy) forward(ctx context.Context, downstream http.ResponseWriter, request Request, observer HeaderObserver) Result {
	started := time.Now()
	target := request.Target
	excluded := make(map[int64]struct{})
	for retries := 0; ; retries++ {
		excluded[target.Backend.ID] = struct{}{}
		result, retryLimit := p.forwardAttempt(ctx, downstream, request, target, started)
		result.RetryCount = retries
		if result.headerTimeout && observer != nil {
			observer.HeaderTimeout(request.Streaming)
		}
		if retries >= retryLimit || request.SelectAlternate == nil {
			return result
		}
		if err := ctx.Err(); err != nil {
			result.Err, result.Cancelled = err, true
			return result
		}
		next, err := request.SelectAlternate(copyExclusions(excluded))
		if cancelled := ctx.Err(); cancelled != nil {
			if err == nil && next.Complete != nil {
				next.Complete(domain.InferenceNeutral)
			}
			result.Err, result.Cancelled = cancelled, true
			return result
		}
		if err != nil {
			result.Err = fmt.Errorf("select retry backend: %w", err)
			return result
		}
		target = next
		request.retryObserver = nil
		if result.headerTimeout {
			request.retryObserver = observer
		}
	}
}

func (p *Proxy) forwardAttempt(
	ctx context.Context,
	downstream http.ResponseWriter,
	request Request,
	target Target,
	started time.Time,
) (result Result, retryLimit int) {
	completed := false
	defer func() {
		panicValue := recover()
		if panicValue == nil {
			return
		}
		if !completed && target.Complete != nil {
			completed = true
			invokeCompletionAfterPanic(target.Complete)
		}
		panic(panicValue)
	}()

	var outcome domain.InferenceOutcome
	result, retryLimit, outcome = p.forwardOnce(ctx, downstream, request, target, started)
	if target.Complete != nil {
		completed = true
		target.Complete(outcome)
	}
	return result, retryLimit
}

func invokeCompletionAfterPanic(complete func(domain.InferenceOutcome)) {
	defer func() { _ = recover() }()
	complete(domain.InferenceNeutral)
}

func (p *Proxy) forwardOnce(
	ctx context.Context,
	downstream http.ResponseWriter,
	request Request,
	target Target,
	started time.Time,
) (Result, int, domain.InferenceOutcome) {
	result := Result{BackendID: target.Backend.ID}
	upstreamURL := strings.TrimRight(target.Backend.BaseURL, "/") + request.Path
	upstream, err := http.NewRequestWithContext(ctx, request.Method, upstreamURL, bytes.NewReader(request.Body))
	if err != nil {
		result.Err = fmt.Errorf("create upstream request: %w", err)
		return result, 0, domain.InferenceNeutral
	}
	upstream.Header = PrepareUpstreamHeaders(request.Headers, request.RequestID, request.Priority, target.UpstreamAPIKey)
	upstream.ContentLength = int64(len(request.Body))
	if upstream.URL.Hostname() == "" || (upstream.URL.Scheme != "http" && upstream.URL.Scheme != "https") {
		result.Err = errors.New("invalid upstream URL")
		return result, 0, domain.InferenceNeutral
	}
	if err := ctx.Err(); err != nil {
		result.Err = err
		result.Cancelled = true
		return result, 0, domain.InferenceNeutral
	}
	if request.retryObserver != nil {
		request.retryObserver.HeaderRetry(request.Streaming)
	}
	response, err := p.client.Do(upstream)
	if err != nil {
		result.Err = err
		if ctx.Err() != nil {
			result.Err = ctx.Err()
			result.Cancelled = true
			return result, 0, domain.InferenceNeutral
		}
		if isResponseHeaderTimeout(err) {
			result.headerTimeout = true
			return result, p.responseHeaderTimeoutRetries, domain.InferenceFailure
		}
		return result, 1, domain.InferenceFailure
	}
	defer response.Body.Close()
	result.Status = response.StatusCode
	var inspector *usageInspector
	if identityRepresentation(response.Header) {
		inspector = newUsageInspector(response.Header.Get("Content-Type"))
	} else {
		result.UsageDiagnostic = "unsupported_encoding"
	}
	copier := responseCopier{
		ctx:        ctx,
		downstream: downstream,
		response:   response,
		inspector:  inspector,
		started:    started,
		result:     &result,
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		copier.commit()
	}
	retryable, outcome := copier.copy()
	if retryable {
		return result, 1, outcome
	}
	return result, 0, outcome
}

// net/http keeps its HTTP/1 and HTTP/2 response-header timer errors private.
// Match the transport error inside Client.Do's URL wrapper. Timeout() alone
// also matches DNS, dial, TLS handshake and whole-client deadlines.
func isResponseHeaderTimeout(err error) bool {
	var requestErr *url.Error
	if !errors.As(err, &requestErr) {
		return false
	}
	timeout, ok := requestErr.Err.(net.Error)
	if !ok || !timeout.Timeout() {
		return false
	}
	switch timeout.Error() {
	case "net/http: timeout awaiting response headers", "http2: timeout awaiting response headers":
		return true
	}
	return false
}

func (c *responseCopier) commit() {
	if c.result.ResponseStarted {
		return
	}
	CopyResponseHeaders(c.downstream.Header(), c.response.Header)
	c.downstream.WriteHeader(c.response.StatusCode)
	c.result.FirstByte = time.Since(c.started)
	c.result.ResponseStarted = true
}

func (c *responseCopier) write(data []byte, provenReadFailure bool) (domain.InferenceOutcome, bool) {
	c.commit()
	written, writeErr := c.downstream.Write(data)
	c.result.BytesSent += int64(written)
	flush(c.downstream)
	c.inspector.Write(data[:written])
	if writeErr == nil && written == len(data) {
		return domain.InferenceNeutral, false
	}
	if writeErr == nil {
		writeErr = io.ErrShortWrite
	}
	c.result.Err = writeErr
	c.result.Cancelled = c.ctx.Err() != nil
	return interruptedOutcome(c.response.StatusCode, provenReadFailure), true
}

func (c *responseCopier) copy() (retryable bool, outcome domain.InferenceOutcome) {
	buffer := make([]byte, 32<<10)
	firstRead := true
	for {
		count, readErr := c.response.Body.Read(buffer)
		provenReadFailure := readErr != nil && !errors.Is(readErr, io.EOF) && c.ctx.Err() == nil
		if provenReadFailure {
			c.result.UpstreamFailure = "upstream_body_read_error"
		}
		if count > 0 {
			if outcome, terminal := c.write(buffer[:count], provenReadFailure); terminal {
				return false, outcome
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				c.commit()
				completeUsageInspection(c.result, c.inspector)
				return false, completedOutcome(c.response.StatusCode)
			}

			c.result.Err = readErr
			c.result.Cancelled = c.ctx.Err() != nil
			if !c.result.Cancelled {
				c.result.UpstreamFailure = "upstream_body_read_error"
			}
			if c.result.Cancelled {
				if firstRead && count == 0 {
					c.result.Err = c.ctx.Err()
				}
				return false, interruptedOutcome(c.response.StatusCode, provenReadFailure)
			}
			retryable := firstRead && count == 0 && !c.result.ResponseStarted &&
				c.response.StatusCode >= http.StatusOK && c.response.StatusCode < http.StatusMultipleChoices
			return retryable, domain.InferenceFailure
		}
		firstRead = false
	}
}

func completeUsageInspection(result *Result, inspector *usageInspector) {
	usage, format, failed := inspector.Result()
	result.Usage = usage
	if failed {
		result.UsageParseFailure = format
		result.UsageDiagnostic = inspector.diagnostic
	}
}

func completedOutcome(status int) domain.InferenceOutcome {
	if status >= http.StatusInternalServerError {
		return domain.InferenceFailure
	}
	return domain.InferenceSuccess
}

func interruptedOutcome(status int, provenReadFailure bool) domain.InferenceOutcome {
	if status >= http.StatusInternalServerError || provenReadFailure {
		return domain.InferenceFailure
	}
	return domain.InferenceNeutral
}

func flush(writer http.ResponseWriter) {
	if flusher, ok := writer.(http.Flusher); ok {
		flusher.Flush()
	}
}

func copyExclusions(source map[int64]struct{}) map[int64]struct{} {
	destination := make(map[int64]struct{}, len(source))
	for id := range source {
		destination[id] = struct{}{}
	}
	return destination
}
