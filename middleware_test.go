package traefik_autostart

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCreateConfigDefaults(t *testing.T) {
	cfg := CreateConfig()
	if cfg.Timeout != defaultTimeout {
		t.Fatalf("Timeout = %d, want %d", cfg.Timeout, defaultTimeout)
	}
	if cfg.URL != defaultURL {
		t.Fatalf("URL = %q, want %q", cfg.URL, defaultURL)
	}
}

func TestNewValidation(t *testing.T) {
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	for _, raw := range []string{"", "   ", "not a url", "ftp://host/wake", "http://", "://bad"} {
		cfg := CreateConfig()
		cfg.URL = raw
		// Empty/blank falls back to default and must succeed; others must fail.
		h, err := New(context.Background(), next, cfg, "x")
		if raw == "" || strings.TrimSpace(raw) == "" {
			if err != nil || h == nil {
				t.Fatalf("New(%q) = %v, %v; want success", raw, h, err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("New(%q) succeeded, want error", raw)
		}
	}
}

func TestNewDefaultsAndToken(t *testing.T) {
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mw, err := New(context.Background(), next, &Config{Timeout: 0, URL: "https://controller.test/wake", Token: " secret "}, "x")
	if err != nil {
		t.Fatal(err)
	}
	a := mw.(*AutoStart)
	if a.timeout != defaultTimeout*time.Second {
		t.Fatalf("timeout = %v", a.timeout)
	}
	if a.token != "secret" {
		t.Fatalf("token = %q", a.token)
	}
}

func TestRequestHost(t *testing.T) {
	cases := map[string]string{
		"example.com":      "example.com",
		"example.com:8080": "example.com",
		"  example.com  ":  "example.com",
		"[::1]:8080":       "::1",
		"[::1]":            "::1",
		"127.0.0.1:5000":   "127.0.0.1",
		"":                 "",
	}
	for in, want := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = in
		if got := requestHost(req); got != want {
			t.Errorf("requestHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestStatusMessage(t *testing.T) {
	cases := map[int]string{
		0:  `Starting container\u2026`,
		4:  `Starting container\u2026`,
		5:  `Waiting for health check\u2026`,
		19: `Waiting for health check\u2026`,
		20: `Registering with Traefik\u2026`,
		39: `Registering with Traefik\u2026`,
		40: `Almost ready\u2026`,
		89: `Almost ready\u2026`,
		90: `Still starting\u2026 (90s)`,
	}
	for elapsed, want := range cases {
		if got := statusMessage(elapsed); got != want {
			t.Errorf("statusMessage(%d) = %q, want %q", elapsed, got, want)
		}
	}
}

func TestGroupToJS(t *testing.T) {
	if got := groupToJS(nil); got != "null" {
		t.Fatalf("groupToJS(nil) = %q", got)
	}
	got := groupToJS([]groupMember{{Name: "a", Status: "ready"}})
	if got != `[{"name":"a","status":"ready"}]` {
		t.Fatalf("groupToJS = %q", got)
	}
}

func newFakeController(t *testing.T, fn http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(fn)
	t.Cleanup(srv.Close)
	return srv
}

func TestCallWakeResponses(t *testing.T) {
	var sawToken atomic.Value
	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s", r.Method)
		}
		if got := r.Header.Get("Authorization"); got != "" {
			sawToken.Store(got)
		}
		var body wakeRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body.Host {
		case "ready.local":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok","container":"app"}`))
		case "starting.local":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"elapsed":3,"group_name":"stack","group":[{"name":"app","status":"ready"},{"name":"db","status":"starting"}]}`))
		case "invalid.local":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`not json`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("host not found"))
		}
	})

	mw, err := New(context.Background(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		&Config{URL: server.URL, Timeout: 5, Token: "tok"}, "x")
	if err != nil {
		t.Fatal(err)
	}
	a := mw.(*AutoStart)

	res, err := a.callWake(context.Background(), "ready.local")
	if err != nil || !res.ready || res.container != "app" {
		t.Fatalf("ready: %+v, %v", res, err)
	}
	if sawToken.Load() != "Bearer tok" {
		t.Fatalf("token header = %v", sawToken.Load())
	}

	res, err = a.callWake(context.Background(), "starting.local")
	if err != nil || res.ready || res.elapsed != 3 || res.groupName != "stack" || len(res.group) != 2 {
		t.Fatalf("starting: %+v, %v", res, err)
	}

	res, err = a.callWake(context.Background(), "invalid.local")
	if err != nil || !res.ready {
		t.Fatalf("invalid body 200 should still be ready: %+v, %v", res, err)
	}

	_, err = a.callWake(context.Background(), "missing.local")
	ctrlErr, ok := err.(*controllerError)
	if !ok || ctrlErr.status != http.StatusNotFound {
		t.Fatalf("missing: err = %v", err)
	}
}

func TestServeHTTPReadyCallsNext(t *testing.T) {
	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	nextCalled := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nextCalled = true
		_, _ = w.Write([]byte("upstream"))
	})
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 5}, "x")

	req := httptest.NewRequest(http.MethodGet, "http://app.local/", nil)
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)

	if !nextCalled {
		t.Fatal("next handler not called")
	}
	if rec.Header().Get("X-Wake-Status") != "ready" {
		t.Fatalf("X-Wake-Status = %q", rec.Header().Get("X-Wake-Status"))
	}
	if rec.Header().Get("X-Traefik-Autostart-Version") != pluginVersion {
		t.Fatalf("X-Traefik-Autostart-Version = %q, want %q", rec.Header().Get("X-Traefik-Autostart-Version"), pluginVersion)
	}
	if rec.Body.String() != "upstream" {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestServeHTTP4xxFailsFast(t *testing.T) {
	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "host not found", http.StatusNotFound)
	})
	nextCalled := false
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { nextCalled = true })
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 5}, "x")

	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://unknown.local/", nil))

	if nextCalled {
		t.Fatal("next should not be called")
	}
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("code = %d, want 502", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "host not found") {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestServeHTTPStreamsLoadingPageUntilReady(t *testing.T) {
	oldInterval := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = oldInterval })

	var calls atomic.Int32
	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"elapsed":1,"container":"app"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	nextCalled := false
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { nextCalled = true })
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 5}, "x")

	req := httptest.NewRequest(http.MethodGet, "http://app.local/path", nil)
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)

	if nextCalled {
		t.Fatal("next should not be called during wake streaming")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code = %d, want 503", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"Starting app",
		"app.local",
		"setTimeout(function(){window.location.reload()},500)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q", want)
		}
	}
}

func TestServeHTTPEscapesHostInLoadingPage(t *testing.T) {
	oldInterval := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = oldInterval })

	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 5}, "x")

	// First request 202, second 200 so the streaming page is served.
	var n atomic.Int32
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "http://x/", nil)
	req.Host = `<script>alert(1)</script>`
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)

	if strings.Contains(rec.Body.String(), "<script>alert(1)</script>") {
		t.Fatal("host was not HTML-escaped")
	}
	if !strings.Contains(rec.Body.String(), "&lt;script&gt;") {
		t.Fatalf("expected escaped host in body, got %q", rec.Body.String())
	}
}

func TestServeHTTPTimesOut(t *testing.T) {
	oldInterval := pollInterval
	pollInterval = 20 * time.Millisecond
	t.Cleanup(func() { pollInterval = oldInterval })

	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"elapsed":0,"container":"slow"}`))
	})
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 1}, "x")

	start := time.Now()
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://slow.local/", nil))
	elapsed := time.Since(start)

	if elapsed < 900*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("timeout elapsed = %v, want ~1s", elapsed)
	}
	if !strings.Contains(rec.Body.String(), "reload") {
		t.Fatalf("expected reload script in body")
	}
}

func TestServeHTTPGroupTitle(t *testing.T) {
	oldInterval := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = oldInterval })

	var n atomic.Int32
	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"elapsed":2,"group_name":"stack","group":[{"name":"app","status":"ready"},{"name":"db","status":"starting"}]}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"elapsed":3,"group_name":"stack","group":[{"name":"app","status":"ready"},{"name":"db","status":"ready"}]}`))
	})
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 5}, "x")

	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://app.local/", nil))
	body := rec.Body.String()
	if !strings.Contains(body, "Starting group: stack") {
		t.Fatalf("missing group title in body")
	}
	if !strings.Contains(body, "db") {
		t.Fatalf("missing group member status")
	}
}

func TestServeHTTPStreamsPageBeforeSlowWakeReturns(t *testing.T) {
	oldInitial, oldInterval := initialWakeWait, pollInterval
	initialWakeWait = 20 * time.Millisecond
	pollInterval = 10 * time.Millisecond
	t.Cleanup(func() { initialWakeWait, pollInterval = oldInitial, oldInterval })

	release := make(chan struct{})
	var once sync.Once
	unlock := func() { once.Do(func() { close(release) }) }
	defer unlock()

	wake := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
	})
	mw, _ := New(context.Background(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		&Config{URL: wake.URL, Timeout: 5}, "x")

	front := httptest.NewServer(mw)
	defer front.Close()

	// Safety net: if the implementation wrongly blocks on the slow wake call,
	// release it so the test fails on timing instead of hanging forever.
	go func() {
		time.Sleep(time.Second)
		unlock()
	}()

	start := time.Now()
	resp, err := front.Client().Get(front.URL)
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("loading page took %v to start streaming; want well under 500ms", elapsed)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("code = %d, want 503", resp.StatusCode)
	}

	unlock()
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "Starting") || !strings.Contains(string(body), "setTimeout(function(){window.location.reload()},500)") {
		t.Fatalf("body missing loading page/reload: %q", body)
	}
}

func TestServeHTTPShowsServerProgressDetails(t *testing.T) {
	oldInterval := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = oldInterval })

	var calls atomic.Int32
	server := newFakeController(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"elapsed":1,"container":"app","group_name":"stack","phase":"pulling","message":"Pulling image for app…","group":[{"name":"app","status":"starting","phase":"pulling","message":"Pulling image for app…","health":"starting"},{"name":"db","status":"ready"}]}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"elapsed":2,"group_name":"stack","group":[{"name":"app","status":"ready"},{"name":"db","status":"ready"}]}`))
	})
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	mw, _ := New(context.Background(), next, &Config{URL: server.URL, Timeout: 5}, "x")

	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://app.local/", nil))
	body := rec.Body.String()

	for _, want := range []string{
		`Pulling image for app…`,
		`"phase":"pulling"`,
		`"message":"Pulling image for app…"`,
		`"health":"starting"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q", want)
		}
	}
}

func TestStatusScriptQuotesServerMessages(t *testing.T) {
	res := wakeResult{message: `Pull </script><script>alert('x')</script> & "done"`}
	got := statusScript(res, 4)
	if strings.Contains(got, "</script>") {
		t.Fatalf("script-breaking message was not escaped: %s", got)
	}
	if !strings.HasPrefix(got, `u("`) {
		t.Fatalf("server message should be double-quoted JSON: %s", got)
	}
	if !strings.Contains(got, `\u003c/script\u003e`) {
		t.Fatalf("expected HTML-sensitive characters escaped: %s", got)
	}
}
