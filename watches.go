package zk

import (
	"slices"
	"sync"
)

type watchType int

const (
	watchTypeData watchType = iota
	watchTypeExist
	watchTypeChild
)

type watchPathType struct {
	path  string
	wType watchType
}

// watches keeps track of the watches that the server has accepted and that haven't
// come to an end yet. It doesn't talk to the server itself.
type watches struct {
	publish func(Event) // told about watches that end without a change

	mu     sync.Mutex // not held while calling publish, which runs user code
	active map[watchPathType][]chan Event
}

func newWatches(publish func(Event)) *watches {
	return &watches{publish: publish, active: make(map[watchPathType][]chan Event)}
}

// add registers a watch. The channel gets exactly one event and is then closed,
// unless the watch is forgotten.
func (w *watches) add(path string, wType watchType) <-chan Event {
	w.mu.Lock()
	defer w.mu.Unlock()

	ch := make(chan Event, 1)
	wpt := watchPathType{path, wType}
	w.active[wpt] = append(w.active[wpt], ch)
	return ch
}

// deliver finishes all watches that were waiting for ev.
func (w *watches) deliver(ev Event) {
	var wTypes []watchType
	switch ev.Type {
	case EventNodeCreated:
		wTypes = []watchType{watchTypeExist}
	case EventNodeDataChanged:
		wTypes = []watchType{watchTypeExist, watchTypeData}
	case EventNodeChildrenChanged:
		wTypes = []watchType{watchTypeChild}
	case EventNodeDeleted:
		wTypes = []watchType{watchTypeExist, watchTypeData, watchTypeChild}
	}

	var finished []chan Event
	w.mu.Lock()
	for _, t := range wTypes {
		wpt := watchPathType{ev.Path, t}
		finished = append(finished, w.active[wpt]...)
		delete(w.active, wpt)
	}
	w.mu.Unlock()

	finish(finished, ev)
}

// forget drops the watch on path that add returned ch for, so that it can be
// garbage collected and isn't restored after reconnecting. The server isn't told;
// it has no more than one watch per path anyway.
func (w *watches) forget(path string, ch <-chan Event) {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, t := range []watchType{watchTypeData, watchTypeExist, watchTypeChild} {
		wpt := watchPathType{path, t}
		w.keep(wpt, slices.DeleteFunc(w.active[wpt], func(c chan Event) bool { return c == ch }))
	}
}

// keep replaces the watches for wpt. The caller must hold w.mu.
func (w *watches) keep(wpt watchPathType, chans []chan Event) {
	if len(chans) == 0 {
		delete(w.active, wpt)
	} else {
		w.active[wpt] = chans
	}
}

// setWatchesOverhead is the size of a packet with a setWatchesRequest without any
// paths: the header, the zxid and the lengths of three lists.
const setWatchesOverhead = 8 + 8 + 3*4

// restore returns the requests that register all watches on a new connection, such
// that the server also reports what has changed since zxid. Packets don't exceed
// limit bytes, except for a single path that is too long by itself.
func (w *watches) restore(zxid int64, limit int) []*setWatchesRequest {
	w.mu.Lock()
	defer w.mu.Unlock()

	var reqs []*setWatchesRequest
	var req *setWatchesRequest
	var size int
	for wpt := range w.active {
		n := 4 + len(wpt.path)
		if req == nil || size+n > limit {
			size = setWatchesOverhead
			req = &setWatchesRequest{
				RelativeZxid: zxid,
				DataWatches:  make([]string, 0),
				ExistWatches: make([]string, 0),
				ChildWatches: make([]string, 0),
			}
			reqs = append(reqs, req)
		}
		size += n
		switch wpt.wType {
		case watchTypeData:
			req.DataWatches = append(req.DataWatches, wpt.path)
		case watchTypeExist:
			req.ExistWatches = append(req.ExistWatches, wpt.path)
		case watchTypeChild:
			req.ChildWatches = append(req.ChildWatches, wpt.path)
		}
	}
	return reqs
}

// end finishes the watches in req, which can't be restored because of err.
func (w *watches) end(req *setWatchesRequest, err error) {
	ended := make(map[watchPathType][]chan Event)
	w.mu.Lock()
	for wType, paths := range map[watchType][]string{
		watchTypeData:  req.DataWatches,
		watchTypeExist: req.ExistWatches,
		watchTypeChild: req.ChildWatches,
	} {
		for _, path := range paths {
			wpt := watchPathType{path, wType}
			if chans, ok := w.active[wpt]; ok {
				ended[wpt] = chans
				delete(w.active, wpt)
			}
		}
	}
	w.mu.Unlock()

	w.tellOwners(ended, err)
}

// endAll finishes all watches because of err.
func (w *watches) endAll(err error) {
	w.mu.Lock()
	ended := w.active
	w.active = make(map[watchPathType][]chan Event)
	w.mu.Unlock()

	w.tellOwners(ended, err)
}

// tellOwners reports watches, which are not in w.active anymore, as ended.
func (w *watches) tellOwners(ended map[watchPathType][]chan Event, err error) {
	for wpt, chans := range ended {
		ev := Event{Type: EventNotWatching, State: StateDisconnected, Path: wpt.path, Err: err}
		w.publish(ev)
		finish(chans, ev)
	}
}

// finish sends the one and only event to the channels of some watches.
func finish(chans []chan Event, ev Event) {
	for _, ch := range chans {
		ch <- ev
		close(ch)
	}
}
