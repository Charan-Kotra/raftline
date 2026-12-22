package kv

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

// event is one finished operation, with when it was called and when it returned.
type event struct {
	kind      Kind
	key       string
	arg       string // for Put and Append
	out       string // for Get
	call, ret time.Duration
}

// linearizable reports whether the history could have come from a single copy
// of the data: some order of the operations must respect real time (if a
// returned before b was called, a comes first) and explain every read.
//
// It is the Wing and Gong search with memoization. Keys are independent, so
// each is checked alone, which keeps the search small. It returns a key with
// no valid order, or "" if there is none.
func linearizable(history []event) (badKey string, ok bool) {
	byKey := map[string][]event{}
	for _, e := range history {
		byKey[e.key] = append(byKey[e.key], e)
	}
	for key, events := range byKey {
		if !linearizableKey(events) {
			return key, false
		}
	}
	return "", true
}

func linearizableKey(events []event) bool {
	sort.Slice(events, func(i, j int) bool { return events[i].call < events[j].call })
	placed := make([]byte, len(events)) // '1' once an operation has its place in the order
	for i := range placed {
		placed[i] = '0'
	}
	failed := map[string]bool{} // operations placed + value: states already known to lead nowhere

	var search func(left int, value string) bool
	search = func(left int, value string) bool {
		if left == 0 {
			return true
		}
		id := string(placed) + value
		if failed[id] {
			return false
		}
		// Only an operation called before every unplaced one returned can be next.
		firstReturn := time.Duration(1<<63 - 1)
		for i, e := range events {
			if placed[i] == '0' && e.ret < firstReturn {
				firstReturn = e.ret
			}
		}
		for i, e := range events {
			if e.call > firstReturn {
				break
			}
			if placed[i] == '1' {
				continue
			}
			next := value
			switch e.kind {
			case Get:
				if e.out != value {
					continue
				}
			case Put:
				next = e.arg
			case Append:
				next = value + e.arg
			}
			placed[i] = '1'
			if search(left-1, next) {
				return true
			}
			placed[i] = '0'
		}
		failed[id] = true
		return false
	}
	return search(len(events), "")
}

// The checker is only useful if it rejects bad histories, so test that first.
func TestCheckerKnownHistories(t *testing.T) {
	put := func(v string, call, ret int) event {
		return event{kind: Put, key: "k", arg: v, call: time.Duration(call), ret: time.Duration(ret)}
	}
	app := func(v string, call, ret int) event {
		return event{kind: Append, key: "k", arg: v, call: time.Duration(call), ret: time.Duration(ret)}
	}
	get := func(v string, call, ret int) event {
		return event{kind: Get, key: "k", out: v, call: time.Duration(call), ret: time.Duration(ret)}
	}
	cases := []struct {
		name    string
		history []event
		want    bool
	}{
		{"read after write", []event{put("a", 0, 1), get("a", 2, 3)}, true},
		{"stale read", []event{put("a", 0, 1), put("b", 2, 3), get("a", 4, 5)}, false},
		{"lost write", []event{put("a", 0, 1), get("", 2, 3)}, false},
		{"overlapping read may see either value", []event{put("a", 0, 1), put("b", 2, 6), get("a", 3, 4)}, true},
		{"reads go back in time", []event{put("a", 0, 1), put("b", 2, 9), get("b", 3, 4), get("a", 5, 6)}, false},
		{"append applied twice", []event{app("x", 0, 1), get("xx", 2, 3)}, false},
		{"concurrent appends in either order", []event{app("x", 0, 5), app("y", 0, 5), get("yx", 6, 7)}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, got := linearizable(c.history); got != c.want {
				t.Fatalf("linearizable = %v, want %v for %s", got, c.want, fmt.Sprint(c.history))
			}
		})
	}
}
