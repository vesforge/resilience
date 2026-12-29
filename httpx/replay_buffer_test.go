package httpx

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/vesforge/resilience/core"
	"github.com/vesforge/resilience/retry"
)

type closeTrack struct {
	io.Reader
	closed bool
}

func (c *closeTrack) Close() error { c.closed = true; return nil }

func TestNegativePerAttemptTimeoutFailsFast(t *testing.T) {
	called := false
	tr := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		called = true
		return nil, errors.New("x")
	}), WithPerAttemptTimeout(-1))
	body := &closeTrack{Reader: strings.NewReader("a")}
	req, _ := http.NewRequest(http.MethodPut, "http://x/", body)
	_, err := tr.RoundTrip(req)
	if !errors.Is(err, core.ErrTimeout) || called || !body.closed {
		t.Fatalf("err=%v called=%v closed=%v", err, called, body.closed)
	}
}

func TestOversizedContentLengthStreamsWithoutBuffering(t *testing.T) {
	rp, _ := retry.New(retry.Config{MaxAttempts: 3})
	attempts := 0
	var got string
	tr := NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		attempts++
		b, _ := io.ReadAll(r.Body)
		got = string(b)
		return nil, errors.New("boom")
	}), WithRetry(rp), WithMaxReplayBodyBytes(2))
	req, _ := http.NewRequest(http.MethodPut, "http://x/", io.NopCloser(strings.NewReader("abcdef")))
	req.ContentLength = 6
	req.GetBody = nil
	_, _ = tr.RoundTrip(req)
	if attempts != 1 || got != "abcdef" {
		t.Fatalf("attempts=%d got=%q", attempts, got)
	}
	_ = time.Second
}
