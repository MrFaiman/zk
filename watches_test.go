package zk

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

// pending returns whether the watch is still waiting, and the event it got if not.
func pending(ch <-chan Event) (Event, bool) {
	select {
	case ev := <-ch:
		return ev, false
	default:
		return Event{}, true
	}
}

func TestWatchesDeliver(t *testing.T) {
	const data, exist, child = watchTypeData, watchTypeExist, watchTypeChild
	for _, tt := range []struct {
		event EventType
		want  []watchType
	}{
		{EventNodeCreated, []watchType{exist}},
		{EventNodeDataChanged, []watchType{data, exist}},
		{EventNodeChildrenChanged, []watchType{child}},
		{EventNodeDeleted, []watchType{data, exist, child}},
	} {
		t.Run(tt.event.String(), func(t *testing.T) {
			w := newWatches(func(ev Event) { t.Errorf("published %+v", ev) })
			here, elsewhere := map[watchType]<-chan Event{}, map[watchType]<-chan Event{}
			for _, wType := range []watchType{data, exist, child} {
				here[wType] = w.add("/a", wType)
				elsewhere[wType] = w.add("/b", wType)
			}

			want := Event{Type: tt.event, Path: "/a"}
			w.deliver(want)
			for wType, ch := range here {
				got, waiting := pending(ch)
				if waiting == slices.Contains(tt.want, wType) {
					t.Errorf("watch of type %d: still waiting is %v", wType, waiting)
				}
				if waiting {
					continue
				}
				if got != want {
					t.Errorf("watch of type %d got %+v, want %+v", wType, got, want)
				}
				if _, open := <-ch; open {
					t.Errorf("watch of type %d got a second event", wType)
				}
			}
			for wType, ch := range elsewhere {
				if ev, waiting := pending(ch); !waiting {
					t.Errorf("watch of type %d on another path got %+v", wType, ev)
				}
			}
			w.deliver(want) // finished watches must not get another event
		})
	}
}

func TestWatchesForget(t *testing.T) {
	for _, wType := range []watchType{watchTypeData, watchTypeExist, watchTypeChild} {
		w := newWatches(func(Event) {})
		a := w.add("/x", wType)
		b := w.add("/x", wType)
		w.forget("/x", a)
		w.forget("/x", a) // no effect
		w.deliver(Event{Type: EventNodeDeleted, Path: "/x"})
		if _, waiting := pending(b); waiting {
			t.Error("the other watch got no event")
		}
		if ev, waiting := pending(a); !waiting {
			t.Errorf("forgotten watch got %+v", ev)
		}

		w.forget("/x", w.add("/x", wType))
		if batches := w.restore(0, 1024); len(batches) != 0 {
			t.Errorf("forgotten watch would be restored: %+v", batches[0].req)
		}
	}
}

func TestWatchesRestore(t *testing.T) {
	const limit = 1024
	w := newWatches(func(Event) {})
	if batches := w.restore(7, limit); len(batches) != 0 {
		t.Errorf("%d requests to restore no watches", len(batches))
	}

	want := map[watchPathType]bool{}
	for i := range 1000 {
		wpt := watchPathType{fmt.Sprintf("/test-%d", i), watchType(i % 3)}
		want[wpt] = true
		w.add(wpt.path, wpt.wType)
		w.add(wpt.path, wpt.wType) // the server needs to know only once
	}

	got := map[watchPathType]bool{}
	batches := w.restore(7, limit)
	buf := make([]byte, bufferSize)
	for _, batch := range batches {
		req := batch.req
		if req.RelativeZxid != 7 {
			t.Errorf("request is relative to %d, want 7", req.RelativeZxid)
		}
		header, err := encodePacket(buf, &requestHeader{})
		if err != nil {
			t.Fatal(err)
		}
		body, err := encodePacket(buf, req)
		if err != nil {
			t.Fatal(err)
		}
		if header+body > limit {
			t.Errorf("packet of %d bytes exceeds the limit of %d", header+body, limit)
		}
		for wType, paths := range map[watchType][]string{
			watchTypeData: req.DataWatches, watchTypeExist: req.ExistWatches, watchTypeChild: req.ChildWatches,
		} {
			for _, path := range paths {
				wpt := watchPathType{path, wType}
				if got[wpt] || !want[wpt] {
					t.Errorf("%+v is restored twice or was never set", wpt)
				}
				got[wpt] = true
			}
		}
	}
	if len(got) != len(want) {
		t.Errorf("%d of %d watches restored", len(got), len(want))
	}
	if len(batches) < 12 || len(batches) > 25 {
		t.Errorf("got %d requests, which is too few or wasteful", len(batches))
	}
}

func TestWatchesEnd(t *testing.T) {
	cause := errors.New("cause")
	var published []Event
	w := newWatches(func(ev Event) { published = append(published, ev) })
	a, a2 := w.add("/a", watchTypeData), w.add("/a", watchTypeData)
	batches := w.restore(0, 1024)
	b := w.add("/b", watchTypeData)
	w.end(batches[0], cause)

	want := Event{Type: EventNotWatching, State: StateDisconnected, Path: "/a", Err: cause}
	for _, ch := range []<-chan Event{a, a2} {
		if ev, waiting := pending(ch); waiting || ev != want {
			t.Errorf("got %+v, want %+v", ev, want)
		}
	}
	if !slices.Equal(published, []Event{want}) {
		t.Errorf("published %+v, want only %+v", published, want)
	}
	if ev, waiting := pending(b); !waiting {
		t.Errorf("watch that wasn't in the request got %+v", ev)
	}

	w.endAll(cause)
	want.Path = "/b"
	if ev, waiting := pending(b); waiting || ev != want {
		t.Errorf("got %+v, want %+v", ev, want)
	}
	if batches := w.restore(0, 1024); len(batches) != 0 {
		t.Errorf("ended watches would be restored: %+v", batches[0].req)
	}
}

// The event callback of the user is free to set watches.
func TestWatchesPublishUnlocked(t *testing.T) {
	var w *watches
	var added <-chan Event
	w = newWatches(func(ev Event) {
		added = w.add("/b", watchTypeData)
	})
	a := w.add("/a", watchTypeData)
	w.endAll(ErrSessionExpired)
	if ev, waiting := pending(a); waiting || ev.Err != ErrSessionExpired {
		t.Errorf("unexpected event %+v", ev)
	}
	if added == nil {
		t.Fatal("nothing was published")
	}
	if ev, waiting := pending(added); !waiting {
		t.Errorf("new watch was ended as well: %+v", ev)
	}
}

// While old watches are being restored, new ones can be set on the same path. The
// server has accepted those, so they must survive if restoring the old ones fails.
func TestWatchesEndSparesNewer(t *testing.T) {
	published := 0
	w := newWatches(func(Event) { published++ })
	old := w.add("/a", watchTypeData)
	batches := w.restore(0, 1024)
	newer := w.add("/a", watchTypeData)

	w.end(batches[0], ErrNoAuth)
	if ev, waiting := pending(old); waiting || ev.Err != ErrNoAuth {
		t.Errorf("old watch got %+v, want %v", ev, ErrNoAuth)
	}
	if ev, waiting := pending(newer); !waiting {
		t.Fatalf("newer watch got %+v", ev)
	}

	w.end(batches[0], ErrNoAuth) // nothing left to end
	if published != 1 {
		t.Errorf("published %d events, want 1", published)
	}

	w.deliver(Event{Type: EventNodeDataChanged, Path: "/a"})
	if ev, waiting := pending(newer); waiting || ev.Type != EventNodeDataChanged {
		t.Errorf("newer watch got %+v", ev)
	}
}
