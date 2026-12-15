package proxy

import (
	"net/http"
	"strconv"
	"strings"
)

var hopByHopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

func PrepareUpstreamHeaders(source http.Header, requestID string, priority int, upstreamAPIKey string) http.Header {
	headers := cloneEndToEndHeaders(source)
	headers.Del("Authorization")
	headers.Set("Accept-Encoding", "identity")
	headers.Set("X-Request-Id", requestID)
	headers.Set("X-Vllm-Priority", strconv.Itoa(priority))
	if upstreamAPIKey != "" {
		headers.Set("Authorization", "Bearer "+upstreamAPIKey)
	}
	return headers
}

func PrepareTokenizationHeaders(source http.Header, requestID, upstreamAPIKey string) http.Header {
	headers := cloneEndToEndHeaders(source)
	for _, key := range []string{"Authorization", "X-Vllm-Priority", "X-LLM-Session-Id", "X-Session-Id", "Content-Length", "Idempotency-Key", "X-Idempotency-Key"} {
		headers.Del(key)
	}
	headers.Set("X-Request-Id", requestID)
	headers.Set("Content-Type", "application/json")
	if upstreamAPIKey != "" {
		headers.Set("Authorization", "Bearer "+upstreamAPIKey)
	}
	return headers
}

func CopyResponseHeaders(destination, source http.Header) {
	clean := cloneEndToEndHeaders(source)
	for key, values := range clean {
		destination.Del(key)
		for _, value := range values {
			destination.Add(key, value)
		}
	}
}

func cloneEndToEndHeaders(source http.Header) http.Header {
	destination := make(http.Header, len(source))
	connectionTokens := make(map[string]struct{})
	for _, value := range source.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			token = http.CanonicalHeaderKey(strings.TrimSpace(token))
			if token != "" {
				connectionTokens[token] = struct{}{}
			}
		}
	}
	hop := make(map[string]struct{}, len(hopByHopHeaders)+len(connectionTokens))
	for _, key := range hopByHopHeaders {
		hop[http.CanonicalHeaderKey(key)] = struct{}{}
	}
	for key := range connectionTokens {
		hop[key] = struct{}{}
	}
	for key, values := range source {
		canonical := http.CanonicalHeaderKey(key)
		if _, blocked := hop[canonical]; blocked {
			continue
		}
		destination[canonical] = append([]string(nil), values...)
	}
	return destination
}

// AcceptsIdentity applies the explicit identity preference before the wildcard.
// Only a valid zero weight excludes the unencoded representation.
func AcceptsIdentity(headers http.Header) bool {
	var identity, wildcard bool
	for key, lines := range headers {
		if !strings.EqualFold(key, "Accept-Encoding") {
			continue
		}
		for _, line := range lines {
			for item := range strings.SplitSeq(line, ",") {
				coding, param, _ := strings.Cut(item, ";")
				coding = strings.TrimSpace(coding)
				name, value, _ := strings.Cut(param, "=")
				zero := false
				if strings.EqualFold(strings.TrimSpace(name), "q") {
					switch strings.TrimSpace(value) {
					case "0", "0.", "0.0", "0.00", "0.000":
						zero = true
					}
				}
				if strings.EqualFold(coding, "identity") {
					if !zero {
						return true
					}
					identity = true
				} else if coding == "*" && zero {
					wildcard = true
				}
			}
		}
	}
	return !identity && !wildcard
}

func identityRepresentation(headers http.Header) bool {
	for _, line := range headers.Values("Content-Encoding") {
		for encoding := range strings.SplitSeq(line, ",") {
			if value := strings.TrimSpace(encoding); value != "" && !strings.EqualFold(value, "identity") {
				return false
			}
		}
	}
	return true
}
