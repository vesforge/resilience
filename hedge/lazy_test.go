package hedge

import (
	"context"
	"testing"
	"time"
)

func TestHugeMaxHedgesDoesNotAllocateHugeChannel(t *testing.T) {
	h, err := New(Config{Delay: time.Hour, MaxHedges: 1 << 50})
	if err != nil {
		t.Fatal(err)
	}
	v, err := Do(context.Background(), h, func(context.Context) (int, error) { return 7, nil })
	if err != nil || v != 7 {
		t.Fatalf("v=%d err=%v", v, err)
	}
}
