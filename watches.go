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

// watchBatch is a part of the watches to restore that fits into one packet.
type watchBatch struct {
	req     *setWatchesRequest
	watches map[watchPathType][]chan Event
}

// restore returns the requests that register all watches on a new connection, such
// that the server also reports what has changed since zxid. Packets don't exceed
// limit bytes, except for a single path that is too long by itself.
func (w *watches) restore(zxid int64, limit int) []*watchBatch {
	w.mu.Lock()
	defer w.mu.Unlock()

	var batches []*watchBatch
	var batch *watchBatch
	var size int
	for wpt, chans := range w.active {
		n := 4 + len(wpt.path)
		if batch == nil || size+n > limit {
			size = setWatchesOverhead
			batch = &watchBatch{
				req: &setWatchesRequest{
					RelativeZxid: zxid,
					DataWatches:  make([]string, 0),
					ExistWatches: make([]string, 0),
					ChildWatches: make([]string, 0),
				},
				watches: make(map[watchPathType][]chan Event),
			}
			batches = append(batches, batch)
		}
		size += n
		batch.watches[wpt] = slices.Clone(chans) // forget modifies it in place
		req := batch.req
		switch wpt.wType {
		case watchTypeData:
			req.DataWatches = append(req.DataWatches, wpt.path)
		case watchTypeExist:
			req.ExistWatches = append(req.ExistWatches, wpt.path)
		case watchTypeChild:
			req.ChildWatches = append(req.ChildWatches, wpt.path)
		}
	}
	return batches
}

// end finishes the watches in batch, which can't be restored because of err. Newer
// watches on the same paths are left alone, since the server has accepted them.
func (w *watches) end(batch *watchBatch, err error) {
	ended := make(map[watchPathType][]chan Event)
	w.mu.Lock()
	for wpt, old := range batch.watches {
		var newer []chan Event
		for _, ch := range w.active[wpt] {
			if slices.Contains(old, ch) {
				ended[wpt] = append(ended[wpt], ch)
			} else {
				newer = append(newer, ch)
			}
		}
		w.keep(wpt, newer)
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
