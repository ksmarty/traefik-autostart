// Package traefik_autostart is a Traefik plugin that wakes Docker containers on request.
package traefik_autostart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// pluginVersion is the released plugin version. It is stamped by the release
// workflow and returned in the X-Traefik-Autostart-Version response header so
// the loaded plugin can be verified independently of the controller image.
const pluginVersion = "0.6.0"

const (
	defaultTimeout = 300 // seconds — generous default to handle slow-starting containers
	defaultURL     = "http://controller:5000/wake"

	wakeRequestTimeout = 5 * time.Second
	maxResponseBody    = 1 << 20 // 1 MiB
)

// pollInterval is the delay between controller polls while streaming the loading page.
// It is a variable so tests can shorten it.
var pollInterval = time.Second

// initialWakeWait is how long the first request waits for the controller before
// streaming the loading page. The page must reach the browser immediately even
// when the controller is slow to answer; the first wake call keeps running in
// the background and its result is folded into the page when it arrives.
var initialWakeWait = 300 * time.Millisecond

// Config is the plugin configuration.
type Config struct {
	// Timeout is the maximum seconds to wait for the controller to wake a container.
	Timeout int `json:"timeout"`
	// URL is the controller's /wake endpoint.
	URL string `json:"url"`
	// Token is an optional bearer token sent as Authorization when the controller
	// has CONTROLLER_TOKEN configured.
	Token string `json:"token,omitempty"`
}

// CreateConfig returns the default plugin configuration.
func CreateConfig() *Config {
	return &Config{
		Timeout: defaultTimeout,
		URL:     defaultURL,
	}
}

// AutoStart is the plugin middleware.
type AutoStart struct {
	next    http.Handler
	timeout time.Duration
	url     string
	token   string
	client  *http.Client
}

// New creates a new AutoStart middleware instance.
func New(_ context.Context, next http.Handler, config *Config, _ string) (http.Handler, error) {
	if config == nil {
		config = CreateConfig()
	}

	timeout := config.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}

	rawURL := strings.TrimSpace(config.URL)
	if rawURL == "" {
		rawURL = defaultURL
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("autostart: invalid controller url %q", rawURL)
	}

	return &AutoStart{
		next:    next,
		timeout: time.Duration(timeout) * time.Second,
		url:     rawURL,
		token:   strings.TrimSpace(config.Token),
		client:  &http.Client{Timeout: wakeRequestTimeout},
	}, nil
}

// groupMember is a single container in a wake group.
type groupMember struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Phase   string `json:"phase,omitempty"`
	Message string `json:"message,omitempty"`
	Health  string `json:"health,omitempty"`
}

// wakeRequest is the payload sent to the controller's /wake endpoint.
type wakeRequest struct {
	Host string `json:"host"`
}

// wakeResponse is the JSON shape of a /wake response from the controller.
type wakeResponse struct {
	Elapsed   int           `json:"elapsed"`
	Phase     string        `json:"phase"`
	Message   string        `json:"message"`
	Group     []groupMember `json:"group"`
	Container string        `json:"container"`
	GroupName string        `json:"group_name"`
}

// wakeResult is the parsed outcome of a single /wake call.
type wakeResult struct {
	ready     bool
	elapsed   int
	phase     string
	message   string
	group     []groupMember
	container string
	groupName string
}

// wakeOutcome is the result of one background /wake call.
type wakeOutcome struct {
	result wakeResult
	err    error
}

// controllerError is a non-200/202 response from the controller.
type controllerError struct {
	status  int
	message string
}

func (e *controllerError) Error() string {
	return fmt.Sprintf("controller returned %d: %s", e.status, e.message)
}

func (a *AutoStart) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	rw.Header().Set("X-Traefik-Autostart-Version", pluginVersion)
	host := requestHost(req)

	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	// Start the first wake call immediately, but do not hold the browser's
	// response hostage to a slow controller. If it does not answer within
	// initialWakeWait, stream the loading page and collect the result in the
	// background.
	pending := make(chan wakeOutcome, 1)
	go func() {
		result, err := a.callWake(ctx, host)
		pending <- wakeOutcome{result: result, err: err}
	}()

	var result wakeResult
	var err error
	haveResult := false
	timer := time.NewTimer(initialWakeWait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return
	case out := <-pending:
		result, err = out.result, out.err
		haveResult = true
		pending = nil
	case <-timer.C:
		// Keep the in-flight wake call; the loading page picks it up.
	}

	if haveResult {
		if result.ready {
			rw.Header().Set("X-Wake-Status", "ready")
			a.next.ServeHTTP(rw, req)
			return
		}

		// A 4xx means the controller will never be able to wake this host (e.g. the
		// route points at a container that isn't managed). Retrying forever would
		// leave the browser spinning, so fail fast.
		var ctrlErr *controllerError
		if errors.As(err, &ctrlErr) && ctrlErr.status >= 400 && ctrlErr.status < 500 {
			log.Printf("autostart: cannot wake %q: %v", host, ctrlErr)
			http.Error(rw, "autostart: "+ctrlErr.message, http.StatusBadGateway)
			return
		}
	}

	a.serveLoadingPage(rw, ctx, host, result, pending)
}

func pageHeading(host string, result wakeResult) (pageTitle, title, subtitle string) {
	isGroup := len(result.group) > 1
	title = host
	switch {
	case isGroup && result.groupName != "":
		title = result.groupName
	case result.container != "":
		title = result.container
	}

	if isGroup {
		pageTitle = "Starting group: " + title
		subtitle = "Group start \u00b7 \u2192 " + host
	} else {
		pageTitle = "Starting " + title
		subtitle = "\u2192 " + host
	}
	return pageTitle, title, subtitle
}

func (a *AutoStart) serveLoadingPage(rw http.ResponseWriter, ctx context.Context, host string, result wakeResult, pending <-chan wakeOutcome) {
	// Stream the loading page over the open HTTP connection. The page is sent
	// immediately so the user sees the spinner at once; poll() pushes <script>
	// chunks into the live document and only reloads once the container is ready.
	rw.Header().Set("Content-Type", "text/html; charset=utf-8")
	rw.Header().Set("X-Accel-Buffering", "no") // disable nginx/proxy buffering
	rw.WriteHeader(http.StatusServiceUnavailable)
	flusher, _ := rw.(http.Flusher)

	pageTitle, title, subtitle := pageHeading(host, result)

	// req.Host is attacker-controlled, so every interpolation into HTML is escaped.
	page := strings.NewReplacer(
		"{{PAGE_TITLE}}", html.EscapeString(pageTitle),
		"{{H1}}", html.EscapeString(title),
		"{{SUBTITLE}}", html.EscapeString(subtitle),
	).Replace(landingPageHTML)
	if !writeString(rw, flusher, page) {
		return
	}

	baseElapsed := result.elapsed
	startedAt := time.Now()
	deadline := startedAt.Add(a.timeout)
	headingKnown := result.container != "" || result.groupName != "" || len(result.group) > 0

	currentElapsed := func() int {
		elapsed := baseElapsed + int(time.Since(startedAt).Seconds())
		if result.elapsed > elapsed {
			elapsed = result.elapsed
		}
		return elapsed
	}

	// apply folds a fresh controller result into the live page. It returns false
	// when writing to the browser failed.
	apply := func(next wakeResult, ready bool) bool {
		result = next
		elapsed := currentElapsed()

		if !headingKnown && (result.container != "" || result.groupName != "" || len(result.group) > 0) {
			pt, h, st := pageHeading(host, result)
			if !push(rw, flusher, fmt.Sprintf("t(%s,%s,%s)", jsString(pt), jsString(h), jsString(st))) {
				return false
			}
			headingKnown = true
		}

		if ready {
			if len(result.group) > 1 {
				// Push the final group state so the page flashes all-green before reload.
				return push(rw, flusher, fmt.Sprintf("u('Ready\\u2026',%d,%s)", elapsed, groupToJS(result.group)))
			}
			return true
		}
		return push(rw, flusher, statusScript(result, elapsed))
	}

	if result.message != "" || len(result.group) > 0 {
		// Show the controller's first progress detail without waiting a full poll.
		if !push(rw, flusher, statusScript(result, currentElapsed())) {
			return
		}
	}

	inFlight := pending
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Browser navigated away — stop streaming.
			return

		case out := <-inFlight:
			inFlight = nil
			if out.err != nil {
				var ctrlErr *controllerError
				if errors.As(out.err, &ctrlErr) && ctrlErr.status >= 400 && ctrlErr.status < 500 {
					log.Printf("autostart: cannot wake %q: %v", host, ctrlErr)
				}
				continue
			}
			if out.result.ready {
				if !apply(out.result, true) {
					return
				}
				push(rw, flusher, "setTimeout(function(){window.location.reload()},500)")
				return
			}
			if !apply(out.result, false) {
				return
			}

		case <-ticker.C:
			if time.Now().After(deadline) {
				log.Printf("autostart: timed out waiting for %q after %s", host, a.timeout)
				push(rw, flusher, "setTimeout(function(){window.location.reload()},3000)")
				return
			}

			if inFlight == nil {
				ch := make(chan wakeOutcome, 1)
				inFlight = ch
				go func() {
					res, err := a.callWake(ctx, host)
					ch <- wakeOutcome{result: res, err: err}
				}()
			}

			// Refresh the elapsed time and current server status every tick even
			// while the next controller poll is still in flight.
			if !push(rw, flusher, statusScript(result, currentElapsed())) {
				return
			}
		}
	}
}

func jsString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		return `""`
	}
	return string(b)
}

// statusScript builds the JS call that updates the loading page. Server-provided
// progress messages are JSON-quoted so arbitrary text cannot break out of the
// inline script; the local fallback keeps its historical JS-escaped form.
func statusScript(result wakeResult, elapsed int) string {
	if msg := strings.TrimSpace(result.message); msg != "" {
		return fmt.Sprintf("u(%s,%d,%s)", jsString(msg), elapsed, groupToJS(result.group))
	}
	return fmt.Sprintf("u('%s',%d,%s)", statusMessage(elapsed), elapsed, groupToJS(result.group))
}

// callWake POSTs to the controller wake endpoint. A 200 means the container is
// ready; a 202 carries elapsed seconds and group statuses for the loading page.
func (a *AutoStart) callWake(ctx context.Context, host string) (wakeResult, error) {
	body, err := json.Marshal(wakeRequest{Host: host})
	if err != nil {
		return wakeResult{}, err
	}

	callCtx, cancel := context.WithTimeout(ctx, wakeRequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, a.url, bytes.NewReader(body))
	if err != nil {
		return wakeResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if a.token != "" {
		req.Header.Set("Authorization", "Bearer "+a.token)
	}

	resp, err := a.client.Do(req)
	if err != nil {
		return wakeResult{}, err
	}
	defer resp.Body.Close()

	reader := io.LimitReader(resp.Body, maxResponseBody)
	switch resp.StatusCode {
	case http.StatusOK, http.StatusAccepted:
		var payload wakeResponse
		// Best-effort decode: a 200 with an empty or malformed body still means ready.
		_ = json.NewDecoder(reader).Decode(&payload)
		return wakeResult{
			ready:     resp.StatusCode == http.StatusOK,
			elapsed:   payload.Elapsed,
			phase:     payload.Phase,
			message:   payload.Message,
			group:     payload.Group,
			container: payload.Container,
			groupName: payload.GroupName,
		}, nil

	default:
		msg, _ := io.ReadAll(reader)
		return wakeResult{}, &controllerError{
			status:  resp.StatusCode,
			message: strings.TrimSpace(string(msg)),
		}
	}
}

// requestHost returns the hostname part of the request Host header, stripping
// the port and IPv6 brackets when present.
func requestHost(req *http.Request) string {
	host := strings.TrimSpace(req.Host)
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		return host[1 : len(host)-1]
	}
	return host
}

// statusMessage derives the loading page status text from total elapsed seconds.
func statusMessage(elapsed int) string {
	switch {
	case elapsed < 5:
		return `Starting container\u2026`
	case elapsed < 20:
		return `Waiting for health check\u2026`
	case elapsed < 40:
		return `Registering with Traefik\u2026`
	case elapsed < 90:
		return `Almost ready\u2026`
	default:
		return fmt.Sprintf(`Still starting\u2026 (%ds)`, elapsed)
	}
}

// writeString writes s to the response and flushes it when supported.
func writeString(rw http.ResponseWriter, flusher http.Flusher, s string) bool {
	if _, err := io.WriteString(rw, s); err != nil {
		return false
	}
	if flusher != nil {
		flusher.Flush()
	}
	return true
}

// push injects a JavaScript expression into the open streaming HTML response.
func push(rw http.ResponseWriter, flusher http.Flusher, js string) bool {
	return writeString(rw, flusher, "<script>"+js+"</script>")
}

// groupToJS converts a group slice to a JSON array literal safe for inline JS.
func groupToJS(group []groupMember) string {
	if len(group) == 0 {
		return "null"
	}
	b, err := json.Marshal(group)
	if err != nil {
		return "null"
	}
	return string(b)
}

// landingPageHTML is the initial chunk streamed to the browser. The document is
// intentionally left unclosed — push() calls extend the live page with <script>
// chunks that update status text or trigger a reload when ready.
const landingPageHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>{{PAGE_TITLE}}</title>
  <style>
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: system-ui, -apple-system, sans-serif;
      display: flex;
      align-items: center;
      justify-content: center;
      min-height: 100vh;
      background: #f3f4f6;
    }
    .card {
      text-align: center;
      padding: 2.5rem 3rem;
      background: #fff;
      border-radius: 12px;
      box-shadow: 0 4px 24px rgba(0,0,0,0.08);
      min-width: 280px;
      max-width: 420px;
    }
    .spinner {
      width: 44px;
      height: 44px;
      border: 3px solid #e5e7eb;
      border-top-color: #3b82f6;
      border-radius: 50%;
      animation: spin 0.75s linear infinite;
      margin: 0 auto 1.5rem;
    }
    @keyframes spin { to { transform: rotate(360deg); } }
    h1       { font-size: 1.1rem; font-weight: 600; color: #111827; margin-bottom: 0.2rem; }
    .subtitle{ font-size: 0.8rem; color: #9ca3af; margin-bottom: 0.9rem; }
    #msg     { font-size: 0.9rem; color: #6b7280; min-height: 1.4em; }
    #sec     { font-size: 0.75rem; color: #9ca3af; margin-top: 0.4rem; min-height: 1em; }
    #grp {
      display: none;
      margin-top: 1rem;
      padding-top: 0.75rem;
      border-top: 1px solid #f3f4f6;
    }
    .gi {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 0.2rem 0;
      font-size: 0.8rem;
    }
    .gn { color: #9ca3af; }
    .gr { color: #22c55e; }
    .gw { color: #f59e0b; }
    .gd { font-size: 0.7rem; color: #9ca3af; margin-top: 0.1rem; }
    .gl { text-align: left; }
  </style>
</head>
<body>
  <div class="card">
    <div class="spinner"></div>
    <h1 id="h1">{{H1}}</h1>
    <p class="subtitle" id="subtitle">{{SUBTITLE}}</p>
    <p id="msg">Starting&hellip;</p>
    <p id="sec"></p>
    <div id="grp"></div>
  </div>
  <script>
    function t(pageTitle, heading, subtitle) {
      document.title = pageTitle;
      document.getElementById('h1').textContent = heading;
      document.getElementById('subtitle').textContent = subtitle;
    }
    function u(msg, secs, group) {
      document.getElementById('msg').textContent = msg;
      document.getElementById('sec').textContent = secs + 's elapsed';
      var g = document.getElementById('grp');
      if (!group || group.length < 2) {
        g.style.display = 'none';
        g.textContent = '';
        return;
      }
      g.style.display = 'block';
      g.textContent = '';
      group.forEach(function(c) {
        var ready = c.status === 'ready' || c.status === 'running';
        var row = document.createElement('div');
        row.className = 'gi';
        var name = document.createElement('span');
        name.className = 'gn';
        name.textContent = c.name;
        var state = document.createElement('span');
        state.className = ready ? 'gr' : 'gw';
        state.textContent = ready ? '\u2713 ready' : '\u25CF ' + (c.status || 'starting');
        row.className = 'gi gl';
        row.appendChild(name);
        row.appendChild(state);
        var detail = c.message || c.health || c.phase || '';
        if (!ready && detail && detail !== c.status) {
          row.style.flexWrap = 'wrap';
          var d = document.createElement('div');
          d.className = 'gd';
          d.style.width = '100%';
          d.textContent = detail;
          row.appendChild(d);
        }
        g.appendChild(row);
      });
    }
    // Fallback: if the HTTP stream closes early (e.g. a proxy resets the connection),
    // this quietly polls in the background. While the stream is alive each fetch returns
    // 503 and is aborted immediately — no visible effect. When the container is ready
    // (non-503) the page reloads seamlessly.
    (function() {
      setInterval(function() {
        var c = new AbortController();
        fetch(location.href, { credentials: 'include', signal: c.signal })
          .then(function(r) { c.abort(); if (r.status !== 503) { location.reload(); } })
          .catch(function() {});
      }, 3000);
    }());
  </script>`
