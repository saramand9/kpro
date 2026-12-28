package httpx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/saramand9/kpro/core"
	"github.com/saramand9/kpro/middleware"
)

func TestRequestQueueHTTPIsolationAndCancellation(t *testing.T) {
	for _, protocol := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(protocol, func(t *testing.T) {
			q, err := middleware.NewRequestQueue(middleware.RequestQueueConfig{
				MaxConcurrent: 1, MaxQueued: 1, MaxWait: 10 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			endpoint := New(Config{})
			release := make(chan struct{})
			endpoint.Post("/commands/{id}", func(c *Context) error {
				id := c.Param("id")
				switch id {
				case "hold":
					<-release
				case "full", "cancel":
					t.Errorf("unexpected handler execution for %s", id)
				}
				return c.Text(http.StatusCreated, id)
			}, q.Middleware())
			endpoint.Get("/status", func(c *Context) error { return c.Text(http.StatusOK, "ok") })

			s := httptest.NewUnstartedServer(endpoint)
			s.EnableHTTP2 = protocol == "HTTP/2.0"
			if s.EnableHTTP2 {
				s.StartTLS()
				s.Client().Transport.(*http.Transport).MaxConnsPerHost = 1
			} else {
				s.Start()
			}
			defer s.Close()
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()

			request := func(ctx context.Context, method, path string) <-chan queueHTTPResponse {
				result := make(chan queueHTTPResponse, 1)
				go func() {
					req, err := http.NewRequestWithContext(ctx, method, s.URL+path, nil)
					if err != nil {
						result <- queueHTTPResponse{err: err}
						return
					}
					resp, err := s.Client().Do(req)
					if err != nil {
						result <- queueHTTPResponse{err: err}
						return
					}
					defer resp.Body.Close()
					body, err := io.ReadAll(resp.Body)
					result <- queueHTTPResponse{resp.Proto, resp.StatusCode, string(body), err}
				}()
				return result
			}
			waitForUsage := func(running, waiting int) {
				t.Helper()
				for {
					stats := q.Snapshot()
					if stats.Running == running && stats.Waiting == waiting {
						return
					}
					if ctx.Err() != nil {
						t.Fatalf("usage %+v, want running %d waiting %d", stats, running, waiting)
					}
					time.Sleep(time.Millisecond)
				}
			}
			held := request(ctx, http.MethodPost, "/commands/hold")
			waitForUsage(1, 0)
			cancelCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			queued := request(cancelCtx, http.MethodPost, "/commands/cancel")
			waitForUsage(1, 1)
			full := <-request(ctx, http.MethodPost, "/commands/full")
			full.check(t, protocol, http.StatusServiceUnavailable, core.ErrOverloaded.Error())
			status := <-request(ctx, http.MethodGet, "/status")
			status.check(t, protocol, http.StatusOK, "ok")
			cancel()
			if got := <-queued; !errors.Is(got.err, context.Canceled) {
				t.Fatalf("canceled request = %+v", got)
			}
			waitForUsage(1, 0)
			next := request(ctx, http.MethodPost, "/commands/next")
			waitForUsage(1, 1)
			unblock()
			heldResponse := <-held
			heldResponse.check(t, protocol, http.StatusCreated, "hold")
			nextResponse := <-next
			nextResponse.check(t, protocol, http.StatusCreated, "next")
			if got := q.Snapshot(); got != (middleware.RequestQueueStats{Full: 1}) {
				t.Fatalf("after drain: %+v", got)
			}
		})
	}
}

type queueHTTPResponse struct {
	protocol string
	status   int
	body     string
	err      error
}

func (r queueHTTPResponse) check(t *testing.T, protocol string, status int, body string) {
	t.Helper()
	if r.err != nil || r.protocol != protocol || r.status != status || r.body != body {
		t.Fatalf("response = %+v, want %s %d %q", r, protocol, status, body)
	}
}
