package discordgo

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"github.com/coder/websocket"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type boundedTransport func(*http.Request) (*http.Response, error)

func (f boundedTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func boundedResponse(r *http.Request, status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: r}
}

type blockedBoundedBody struct {
	entered chan struct{}
	release chan struct{}
	reader  io.Reader
	once    bool
}

func (b *blockedBoundedBody) Read(p []byte) (int, error) {
	if !b.once {
		b.once = true
		close(b.entered)
		<-b.release
	}
	return b.reader.Read(p)
}
func (b *blockedBoundedBody) Close() error { return nil }
func TestBoundedRESTHoldsRouteUntilCooldown(t *testing.T) {
	s, _ := New("")
	calls := 0
	body := &blockedBoundedBody{entered: make(chan struct{}), release: make(chan struct{}), reader: strings.NewReader(`{"retry_after":0.3}`)}
	s.Client = &http.Client{Transport: boundedTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		if calls > 1 {
			t.Error("same route issued before cooldown")
		}
		resp := boundedResponse(r, 429, "")
		resp.Body = body
		resp.Header.Set("X-RateLimit-Remaining", "5")
		return resp, nil
	})}
	done := make(chan error, 1)
	go func() {
		_, err := s.Request("GET", "https://audit.invalid/same", nil, WithRetryOnRatelimit(false))
		done <- err
	}()
	<-body.entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := s.Request("GET", "https://audit.invalid/same", nil, WithContext(ctx))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	close(body.release)
	if err = <-done; err == nil {
		t.Fatal("missing rate limit")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	_, err = s.Request("GET", "https://audit.invalid/same", nil, WithContext(ctx2))
	if !errors.Is(err, context.DeadlineExceeded) || calls != 1 {
		t.Fatalf("remaining bypass err %v calls %d", err, calls)
	}
}

func TestBoundedGatewayStreamReadAhead(t *testing.T) {
	s, _ := New("")
	s.zlibPipeReader, s.zlibPipeWriter = io.Pipe()
	defer s.closeZLib()
	var wire bytes.Buffer
	writer := zlib.NewWriter(&wire)
	for _, value := range []string{`{"op":11,"d":null}`, `{"op":11,"d":{"ok":true}}`} {
		start := wire.Len()
		_, _ = io.WriteString(writer, value)
		_ = writer.Flush()
		evt, err := s.decodeGatewayEvent(websocket.MessageBinary, append([]byte(nil), wire.Bytes()[start:]...))
		if err != nil || evt.Operation != 11 {
			t.Fatalf("stream event %v err %v", evt, err)
		}
	}
	_ = writer.Close()
}

func boundedSocket(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		accepted <- conn
	}))
	t.Cleanup(server.Close)
	client, _, err := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	peer := <-accepted
	t.Cleanup(func() { _ = client.CloseNow(); _ = peer.CloseNow() })
	return client, peer
}
func TestBoundedGatewayListenerFailureAndReplacement(t *testing.T) {
	client, peer := boundedSocket(t)
	s, _ := New("")
	s.ShouldReconnectOnError = false
	s.wsConn = client
	s.wsConnCtx, s.wsConnCancel = context.WithCancel(context.Background())
	s.listening = make(chan interface{})
	done := make(chan struct{})
	go func() { s.listen(s.wsConnCtx, client, s.listening); close(done) }()
	go func() {
		_ = peer.Write(context.Background(), websocket.MessageText, []byte("{"))
		_, _, _ = peer.Read(context.Background())
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("decoder error did not terminate listener")
	}
	if s.wsConn != nil || s.zlibJSON != nil {
		t.Fatal("poisoned connection retained")
	}
	old, _ := boundedSocket(t)
	replacement, _ := boundedSocket(t)
	s.wsConn = replacement
	if closed, err := s.closeIfCurrent(old, websocket.StatusNormalClosure); closed || err != nil || s.wsConn != replacement {
		t.Fatal("old listener closed replacement")
	}
}
func TestBoundedREST429Budget(t *testing.T) {
	s, _ := New("")
	s.MaxRestRetries = 2
	calls := 0
	s.Client = &http.Client{Transport: boundedTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		return boundedResponse(r, 429, `{"retry_after":0}`), nil
	})}
	_, err := s.Request("GET", "https://audit.invalid/test", nil)
	if err == nil || calls != 3 {
		t.Fatalf("calls %d err %v", calls, err)
	}
}
func TestBoundedRESTCancelAndGlobal(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(map[bool]string{false: "body", true: "headers"}[headers], func(t *testing.T) {
			s, _ := New("")
			calls := 0
			s.Client = &http.Client{Transport: boundedTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				resp := boundedResponse(r, 429, `{"global":true,"retry_after":0.3}`)
				if headers {
					resp = boundedResponse(r, 429, `{"retry_after":0.3}`)
					resp.Header.Set("X-RateLimit-Global", "true")
					resp.Header.Set("Retry-After", "0.3")
				}
				return resp, nil
			})}
			_, err := s.Request("GET", "https://audit.invalid/first", nil, WithRetryOnRatelimit(false))
			if err == nil {
				t.Fatal("expected rate limit")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			started := time.Now()
			_, err = s.Request("GET", "https://audit.invalid/second", nil, WithContext(ctx))
			if !errors.Is(err, context.DeadlineExceeded) || calls != 1 || time.Since(started) > 250*time.Millisecond {
				t.Fatalf("err %v calls %d", err, calls)
			}
		})
	}
	s, _ := New("")
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	s.Client = &http.Client{Transport: boundedTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		cancel()
		return boundedResponse(r, 429, `{"retry_after":10}`), nil
	})}
	started := time.Now()
	_, err := s.Request("GET", "https://audit.invalid/test", nil, WithContext(ctx))
	if !errors.Is(err, context.Canceled) || calls != 1 || time.Since(started) > 250*time.Millisecond {
		t.Fatalf("cancel err %v calls %d", err, calls)
	}
}
func TestBoundedRESTNonceOnRetry(t *testing.T) {
	s, _ := New("")
	calls := 0
	s.Client = &http.Client{Transport: boundedTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		var p map[string]any
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Fatal(err)
		}
		if p["nonce"] != "123" || p["enforce_nonce"] != true {
			t.Fatalf("nonce not enforced")
		}
		if calls == 1 {
			return boundedResponse(r, 502, `{}`), nil
		}
		return boundedResponse(r, 200, `{"id":"456","author":{"id":"789"}}`), nil
	})}
	_, err := s.ChannelMessageSendComplex("123", &MessageSend{Nonce: "123", Content: "synthetic"})
	if err != nil || calls != 2 {
		t.Fatalf("calls %d err %v", calls, err)
	}
}

type boundedBody struct {
	n      int64
	closed bool
}

func (b *boundedBody) Read(p []byte) (int, error) {
	if b.n <= 0 {
		return 0, io.EOF
	}
	n := min(int64(len(p)), b.n)
	for i := range p[:n] {
		p[i] = 'x'
	}
	b.n -= n
	return int(n), nil
}
func (b *boundedBody) Close() error { b.closed = true; return nil }
func TestBoundedRESTBodyAndDelay(t *testing.T) {
	s, _ := New("")
	body := &boundedBody{n: 2 * maxRESTResponseBytes}
	s.Client = &http.Client{Transport: boundedTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body, Request: r}, nil
	})}
	_, err := s.Request("GET", "https://audit.invalid/test", nil)
	if err == nil || !body.closed || body.n < maxRESTResponseBytes-1 {
		t.Fatalf("unbounded body %d closed %v err %v", body.n, body.closed, err)
	}
	for _, input := range []string{`{"retry_after":-1}`, `{"retry_after":1e100}`} {
		var rl TooManyRequests
		if json.Unmarshal([]byte(input), &rl) == nil {
			t.Fatal("accepted invalid cooldown")
		}
	}
}
func TestBoundedGatewayDecodedPayload(t *testing.T) {
	s, _ := New("")
	s.zlibPipeReader, s.zlibPipeWriter = io.Pipe()
	defer s.closeZLib()
	var compressed bytes.Buffer
	zw := zlib.NewWriter(&compressed)
	_, _ = io.WriteString(zw, `{"op":0,"d":"`)
	_, _ = io.Copy(zw, io.LimitReader(&boundedBody{n: maxGatewayPayloadBytes + 1}, maxGatewayPayloadBytes+1))
	_, _ = io.WriteString(zw, `"}`)
	_ = zw.Close()
	if _, err := s.onEvent(websocket.MessageBinary, compressed.Bytes(), false); err == nil {
		t.Fatal("accepted oversized decoded gateway event")
	}
	if _, err := s.onEvent(websocket.MessageText, make([]byte, maxGatewayPayloadBytes+1), false); err == nil {
		t.Fatal("accepted oversized text event")
	}
}

func TestBoundedBootstrapBodies(t *testing.T) {
	for _, advertised := range []bool{false, true} {
		body := &boundedCountBody{remaining: maxRESTResponseBytes + 50}
		resp := &http.Response{Body: body, ContentLength: -1}
		if advertised {
			resp.ContentLength = int64(body.remaining)
		}
		if _, err := readDroidBody(resp); err == nil {
			t.Fatal("oversized bootstrap accepted")
		}
		if body.read > maxRESTResponseBytes+1 || advertised && body.read != 0 {
			t.Fatalf("read %d", body.read)
		}
	}
}

type boundedCountBody struct{ remaining, read int }

func (b *boundedCountBody) Read(p []byte) (int, error) {
	if b.remaining == 0 {
		return 0, io.EOF
	}
	n := min(len(p), b.remaining)
	b.remaining -= n
	b.read += n
	return n, nil
}
func (b *boundedCountBody) Close() error { return nil }

func TestBoundedGatewayExactDecodedLimit(t *testing.T) {
	s, _ := New("")
	s.zlibPipeReader, s.zlibPipeWriter = io.Pipe()
	defer s.closeZLib()
	const prefix = `{"op":11,"d":"`
	const suffix = `"}`
	var compressed bytes.Buffer
	writer := zlib.NewWriter(&compressed)
	_, _ = io.WriteString(writer, prefix)
	_, _ = io.Copy(writer, io.LimitReader(strings.NewReader(strings.Repeat("a", maxGatewayPayloadBytes-len(prefix)-len(suffix))), int64(maxGatewayPayloadBytes-len(prefix)-len(suffix))))
	_, _ = io.WriteString(writer, suffix)
	_ = writer.Flush()
	evt, err := s.decodeGatewayEvent(websocket.MessageBinary, compressed.Bytes())
	if err != nil || evt.Operation != 11 {
		t.Fatalf("exact limit rejected: %v", err)
	}
	_ = writer.Close()
}
