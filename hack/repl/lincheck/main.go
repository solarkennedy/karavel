// lincheck drives a replicated Karavel store through every replica at
// once and checks that what the clients saw is linearizable.
//
// The workload is a handful of registers (ConfigMaps): each client is
// bound to one replica and writes a register (an unconditional PUT of a
// unique value), reads one (GET), or lists them all, as fast as it can,
// recording when each call started and returned and what came back.
// Meanwhile something else (hack/repl/lincheck.sh) kills, pauses and
// restarts replicas.
//
// The check uses what the store tells us. Every write is one operation
// in one log, and its resourceVersion is its position in that log; a
// read returns the resourceVersion of the object it saw. So each
// operation has a position in a single order, and the history is
// linearizable exactly when that order agrees with real time:
//
//   - if A returned before B was called, then B's position is not before
//     A's (and strictly after it if B is a write);
//   - a list's own resourceVersion is not before any write that returned
//     before the list was called, on any register;
//   - a version always carries the value its write wrote.
//
// Watches are checked too, against what Karavel promises of them
// (docs/COMPATIBILITY.md §3): events arrive in log order, each once,
// each a write somebody made; and a write may be left out only if a
// later write to the same object follows it (the cursor found its slot
// already reused, and the later record carries the current state). A
// watcher on every replica lists the registers and watches from the
// list's version, resuming from the last version it saw whenever the
// stream ends and listing again only when told its version is gone
// (410). Between a list and the last event that followed it, an
// acknowledged write that did not arrive must have been superseded: a
// later event for its register arrived, or a later version of the
// register exists beyond the last event. Anything else is a gap.
//
// A write the client got no answer for may or may not have happened. If
// some read saw its value, it happened, at the version that read
// reports, and must then obey the same rule from the moment it was
// called.
//
// Usage: lincheck -urls http://a,http://b,http://c [-duration 30s]
//
//	[-clients 3] [-keys 3] [-timeout 2s] [-history file]
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type item struct {
	Key   string `json:"key"`
	RV    uint64 `json:"rv"`
	Value string `json:"value"`
}

// op is one call as its client saw it. Times are nanoseconds since the
// run began, from the monotonic clock.
type op struct {
	Client int    `json:"client"`
	URL    int    `json:"url"`
	Kind   string `json:"kind"` // write, read, list
	Key    string `json:"key,omitempty"`
	Start  int64  `json:"start"`
	End    int64  `json:"end"`
	Status int    `json:"status"` // HTTP status, 0 if none came back
	OK     bool   `json:"ok"`
	RV     uint64 `json:"rv,omitempty"`     // write: its version; read: the version seen
	Value  string `json:"value,omitempty"`  // write: the value written; read: the value seen
	ListRV uint64 `json:"listRV,omitempty"` // list: the list's resourceVersion
	Items  []item `json:"items,omitempty"`
}

type object struct {
	Metadata struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Data  map[string]string `json:"data"`
	Items []object          `json:"items"`
}

func rv(s string) uint64 {
	v, _ := strconv.ParseUint(s, 10, 64)
	return v
}

func body(key, value string) []byte {
	b, _ := json.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]string{"name": key, "namespace": "default"},
		"data":     map[string]string{"v": value},
	})
	return b
}

const path = "/api/v1/namespaces/default/configmaps"

func call(c *http.Client, method, url string, b []byte) (int, *object) {
	req, _ := http.NewRequest(method, url, bytes.NewReader(b))
	if b != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil
	}
	var o object
	if resp.StatusCode/100 == 2 && json.Unmarshal(raw, &o) != nil {
		return 0, nil
	}
	return resp.StatusCode, &o
}

// segment is what one watcher saw between a list and the next list:
// every event, in arrival order.
type segment struct {
	URL    int    `json:"url"`
	From   uint64 `json:"from"` // the list's resourceVersion
	Events []item `json:"events"`
	Resume int    `json:"resumes"` // times the stream was reopened from the last version seen
}

type watchEvent struct {
	Type   string `json:"type"`
	Object struct {
		object
		Code int `json:"code"`
	} `json:"object"`
}

// watcher follows the registers on one replica until stop is closed.
func watcher(u int, base, prefix string, stop <-chan struct{}) []segment {
	var segs []segment
	hc := &http.Client{Timeout: 3 * time.Second}
	stream := &http.Client{}
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}
	for !stopped() {
		st, l := call(hc, "GET", base+path, nil)
		if st != 200 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		seg := segment{URL: u, From: rv(l.Metadata.ResourceVersion)}
		last := seg.From
		gone := false
		for !gone && !stopped() {
			// One stream; it ends when the replica goes away or nothing
			// arrives for a while (a paused replica looks like that).
			ctx, cancel := context.WithCancel(context.Background())
			var idle atomic.Int64
			idle.Store(time.Now().UnixNano())
			go func() {
				for ctx.Err() == nil {
					if stopped() || time.Since(time.Unix(0, idle.Load())) > 1500*time.Millisecond {
						cancel()
					}
					time.Sleep(50 * time.Millisecond)
				}
			}()
			req, _ := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("%s%s?watch=true&resourceVersion=%d", base, path, last), nil)
			resp, err := stream.Do(req)
			if err != nil {
				cancel()
				time.Sleep(50 * time.Millisecond)
				seg.Resume++
				continue
			}
			if resp.StatusCode == 410 {
				gone = true
			} else if resp.StatusCode == 200 {
				dec := json.NewDecoder(resp.Body)
				for {
					var e watchEvent
					if dec.Decode(&e) != nil {
						break
					}
					idle.Store(time.Now().UnixNano())
					if e.Type == "ERROR" {
						if e.Object.Code == 410 {
							gone = true
						}
						break
					}
					erv := rv(e.Object.Metadata.ResourceVersion)
					if strings.HasPrefix(e.Object.Metadata.Name, prefix+"-") {
						seg.Events = append(seg.Events, item{e.Object.Metadata.Name, erv, e.Object.Data["v"]})
					}
					if erv > last {
						last = erv
					}
				}
			} else {
				time.Sleep(50 * time.Millisecond)
			}
			resp.Body.Close()
			cancel()
			if !gone {
				seg.Resume++
			}
		}
		segs = append(segs, seg)
	}
	return segs
}

func main() {
	urlsFlag := flag.String("urls", "", "comma-separated replica URLs")
	duration := flag.Duration("duration", 30*time.Second, "how long to run")
	clients := flag.Int("clients", 3, "clients per replica")
	nkeys := flag.Int("keys", 3, "registers")
	timeout := flag.Duration("timeout", 2*time.Second, "per-call timeout")
	history := flag.String("history", "", "write the history here (JSON lines)")
	prefix := flag.String("prefix", "reg", "register name prefix")
	flag.Parse()
	urls := strings.Split(*urlsFlag, ",")
	if *urlsFlag == "" {
		fmt.Fprintln(os.Stderr, "-urls is required")
		os.Exit(2)
	}
	keys := make([]string, *nkeys)
	setup := &http.Client{Timeout: 5 * time.Second}
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", *prefix, i)
		for try := 0; ; try++ {
			st, _ := call(setup, "POST", urls[try%len(urls)]+path, body(keys[i], "init"))
			if st == 201 || st == 409 {
				break
			}
			if try > 100 {
				fmt.Fprintf(os.Stderr, "cannot create %s: status %d\n", keys[i], st)
				os.Exit(2)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	stopWatch := make(chan struct{})
	var wmu sync.Mutex
	var segments []segment
	var wwg sync.WaitGroup
	for u := range urls {
		wwg.Add(1)
		go func(u int) {
			defer wwg.Done()
			segs := watcher(u, urls[u], *prefix, stopWatch)
			wmu.Lock()
			segments = append(segments, segs...)
			wmu.Unlock()
		}(u)
	}
	time.Sleep(300 * time.Millisecond)

	t0 := time.Now()
	var mu sync.Mutex
	var ops []op
	var wg sync.WaitGroup
	for u := range urls {
		for c := 0; c < *clients; c++ {
			id := u**clients + c
			wg.Add(1)
			go func(u, id int) {
				defer wg.Done()
				hc := &http.Client{Timeout: *timeout, Transport: &http.Transport{MaxIdleConnsPerHost: 2}}
				rng := rand.New(rand.NewSource(int64(id) + time.Now().UnixNano()))
				var mine []op
				for n := 0; time.Since(t0) < *duration; n++ {
					o := op{Client: id, URL: u, Key: keys[rng.Intn(len(keys))]}
					switch p := rng.Intn(100); {
					case p < 35:
						o.Kind, o.Value = "write", fmt.Sprintf("c%d-%d", id, n)
						o.Start = int64(time.Since(t0))
						st, obj := call(hc, "PUT", urls[u]+path+"/"+o.Key, body(o.Key, o.Value))
						o.End, o.Status = int64(time.Since(t0)), st
						if st == 200 {
							o.OK, o.RV = true, rv(obj.Metadata.ResourceVersion)
						}
					case p < 85:
						o.Kind = "read"
						o.Start = int64(time.Since(t0))
						st, obj := call(hc, "GET", urls[u]+path+"/"+o.Key, nil)
						o.End, o.Status = int64(time.Since(t0)), st
						if st == 200 {
							o.OK, o.RV, o.Value = true, rv(obj.Metadata.ResourceVersion), obj.Data["v"]
						}
					default:
						o.Kind, o.Key = "list", ""
						o.Start = int64(time.Since(t0))
						st, obj := call(hc, "GET", urls[u]+path, nil)
						o.End, o.Status = int64(time.Since(t0)), st
						if st == 200 {
							o.OK, o.ListRV = true, rv(obj.Metadata.ResourceVersion)
							for _, it := range obj.Items {
								if strings.HasPrefix(it.Metadata.Name, *prefix+"-") {
									o.Items = append(o.Items, item{it.Metadata.Name, rv(it.Metadata.ResourceVersion), it.Data["v"]})
								}
							}
						}
					}
					mine = append(mine, o)
					if !o.OK {
						time.Sleep(20 * time.Millisecond)
					}
				}
				mu.Lock()
				ops = append(ops, mine...)
				mu.Unlock()
			}(u, id)
		}
	}
	wg.Wait()
	// Let the watchers drain what the last writes produced.
	time.Sleep(2 * time.Second)
	close(stopWatch)
	wwg.Wait()

	if *history != "" {
		f, err := os.Create(*history)
		if err == nil {
			enc := json.NewEncoder(f)
			for i := range ops {
				_ = enc.Encode(&ops[i])
			}
			for i := range segments {
				_ = enc.Encode(map[string]any{"kind": "watch", "segment": &segments[i]})
			}
			f.Close()
		}
	}
	violations := check(ops, len(urls))
	violations = append(violations, checkWatches(ops, segments, len(urls))...)
	if len(violations) > 0 {
		// Grouped by kind (the text before the first colon), a few of each.
		kinds := map[string][]string{}
		var order []string
		for _, v := range violations {
			k, _, _ := strings.Cut(v, ":")
			if strings.HasPrefix(k, "reg-") || k == "log order" {
				k = "stale or out-of-order read/write"
			}
			if _, ok := kinds[k]; !ok {
				order = append(order, k)
			}
			kinds[k] = append(kinds[k], v)
		}
		for _, k := range order {
			fmt.Printf("%d × %s\n", len(kinds[k]), k)
			for i, v := range kinds[k] {
				if i == 4 {
					break
				}
				fmt.Println("  VIOLATION:", v)
			}
		}
		fmt.Printf("NOT LINEARIZABLE: %d violations\n", len(violations))
		os.Exit(1)
	}
	fmt.Println("linearizable; watches complete")
}

type count struct{ ok, failed int }

// ev is an operation on one register, placed in the log's order.
type ev struct {
	o     *op
	write bool
	pos   uint64
	start int64
	end   int64 // a write with no answer never "returned": maxInt
	note  string
}

func ms(ns int64) string { return fmt.Sprintf("%.1fms", float64(ns)/1e6) }

func check(ops []op, nurls int) []string {
	var out []string
	bad := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }

	// Counts, per replica.
	counts := map[string][]count{"write": make([]count, nurls), "read": make([]count, nurls), "list": make([]count, nurls)}
	for i := range ops {
		c := &counts[ops[i].Kind][ops[i].URL]
		if ops[i].OK {
			c.ok++
		} else {
			c.failed++
		}
	}
	for _, k := range []string{"write", "read", "list"} {
		fmt.Printf("%-5s", k)
		for u, c := range counts[k] {
			fmt.Printf("  replica %d: %d ok, %d failed", u+1, c.ok, c.failed)
		}
		fmt.Println()
	}

	// Which version each written value has: known for an acknowledged
	// write, learned from readers for one that got no answer.
	acked := map[string]uint64{}  // value -> version
	byRV := map[uint64]string{}   // version -> value
	attempted := map[string]*op{} // value -> its write
	for i := range ops {
		o := &ops[i]
		if o.Kind != "write" {
			continue
		}
		attempted[o.Value] = o
		if o.OK {
			if prev, dup := byRV[o.RV]; dup {
				bad("two writes got version %d: %q and %q", o.RV, prev, o.Value)
			}
			acked[o.Value], byRV[o.RV] = o.RV, o.Value
		}
	}
	observed := map[string]uint64{} // unanswered write's value -> the version readers saw it at
	seen := func(o *op, key string, rv uint64, value string) {
		if value == "init" {
			return
		}
		w, ok := attempted[value]
		if !ok || w.Key != key {
			bad("%s on replica %d at %s saw %s=%q@%d, which nobody wrote there", o.Kind, o.URL+1, ms(o.Start), key, value, rv)
			return
		}
		if want, ok := acked[value]; ok {
			if want != rv {
				bad("%s on replica %d saw %s=%q at version %d; its write was acknowledged at %d", o.Kind, o.URL+1, key, value, rv, want)
			}
			return
		}
		if prev, ok := observed[value]; ok && prev != rv {
			bad("%s=%q seen at two versions, %d and %d", key, value, prev, rv)
		}
		if other, ok := byRV[rv]; ok && other != value {
			bad("version %d is %q for its writer and %q for a reader", rv, other, value)
		}
		observed[value] = rv
	}

	const never = int64(^uint64(0) >> 1)
	perKey := map[string][]ev{}
	var global []ev // writes and lists, across registers
	add := func(key string, e ev) { perKey[key] = append(perKey[key], e) }
	for i := range ops {
		o := &ops[i]
		if !o.OK {
			continue
		}
		switch o.Kind {
		case "read":
			seen(o, o.Key, o.RV, o.Value)
			add(o.Key, ev{o: o, pos: o.RV, start: o.Start, end: o.End})
		case "list":
			for _, it := range o.Items {
				seen(o, it.Key, it.RV, it.Value)
				if it.RV > o.ListRV {
					bad("list on replica %d at version %d holds %s at the later version %d", o.URL+1, o.ListRV, it.Key, it.RV)
				}
				add(it.Key, ev{o: o, pos: it.RV, start: o.Start, end: o.End})
			}
			global = append(global, ev{o: o, pos: o.ListRV, start: o.Start, end: o.End})
		}
	}
	unknownSeen, unanswered := 0, 0
	for i := range ops {
		o := &ops[i]
		if o.Kind != "write" {
			continue
		}
		switch {
		case o.OK:
			e := ev{o: o, write: true, pos: o.RV, start: o.Start, end: o.End}
			add(o.Key, e)
			global = append(global, e)
		default:
			unanswered++
			if at, ok := observed[o.Value]; ok {
				unknownSeen++
				e := ev{o: o, write: true, pos: at, start: o.Start, end: never, note: " (no answer; seen by a reader)"}
				add(o.Key, e)
				global = append(global, e)
			}
		}
	}

	// Real time against log order. For each event, the latest position
	// among events that had returned before it was called must not be
	// after its own.
	order := func(what string, evs []ev) (worst uint64) {
		byEnd := make([]int, len(evs))
		for i := range byEnd {
			byEnd[i] = i
		}
		sort.Slice(byEnd, func(a, b int) bool { return evs[byEnd[a]].end < evs[byEnd[b]].end })
		byStart := make([]int, len(evs))
		copy(byStart, byEnd)
		sort.Slice(byStart, func(a, b int) bool { return evs[byStart[a]].start < evs[byStart[b]].start })
		j, max, maxAt := 0, uint64(0), -1
		for _, bi := range byStart {
			b := &evs[bi]
			for j < len(byEnd) && evs[byEnd[j]].end < b.start {
				if a := &evs[byEnd[j]]; a.pos >= max {
					max, maxAt = a.pos, byEnd[j]
				}
				j++
			}
			if maxAt < 0 {
				continue
			}
			if b.pos < max || (b.write && b.pos == max) {
				a := &evs[maxAt]
				if max-b.pos > worst {
					worst = max - b.pos
				}
				bad("%s: %s on replica %d called at %s got version %d%s, but a %s on replica %d had already returned at %s with version %d (%d behind)",
					what, b.o.Kind, b.o.URL+1, ms(b.start), b.pos, b.note, a.o.Kind, a.o.URL+1, ms(a.end), a.pos, max-b.pos)
			}
		}
		return worst
	}
	keys := make([]string, 0, len(perKey))
	for k := range perKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		order(k, perKey[k])
	}
	order("log order", global)
	fmt.Printf("checked %d operations on %d registers; %d writes without an answer, %d of them seen to have happened\n",
		len(ops), len(perKey), unanswered, unknownSeen)
	return out
}

// checkWatches: within a segment (a list, then events resumed across
// reconnects), versions only go up, every event is a write somebody
// made, and an acknowledged write between the list and the last event
// is either there or superseded.
func checkWatches(ops []op, segs []segment, nurls int) []string {
	var out []string
	bad := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
	type w struct {
		key, value string
	}
	acked := map[uint64]w{}
	attempted := map[string]string{} // value -> key
	var ackedRVs []uint64
	// Every version of each register anyone saw, by any means.
	newest := map[string]uint64{}
	saw := func(key string, v uint64) {
		if v > newest[key] {
			newest[key] = v
		}
	}
	for i := range ops {
		o := &ops[i]
		switch {
		case o.Kind == "write":
			attempted[o.Value] = o.Key
			if o.OK {
				acked[o.RV] = w{o.Key, o.Value}
				ackedRVs = append(ackedRVs, o.RV)
				saw(o.Key, o.RV)
			}
		case o.OK && o.Kind == "read":
			saw(o.Key, o.RV)
		case o.OK:
			for _, it := range o.Items {
				saw(it.Key, it.RV)
			}
		}
	}
	for si := range segs {
		for _, e := range segs[si].Events {
			saw(e.Key, e.RV)
		}
	}
	sort.Slice(ackedRVs, func(a, b int) bool { return ackedRVs[a] < ackedRVs[b] })
	per := make([]struct{ segs, events, resumes, due, coalesced int }, nurls)
	for si := range segs {
		seg := &segs[si]
		p := &per[seg.URL]
		p.segs++
		p.events += len(seg.Events)
		p.resumes += seg.Resume
		got := map[uint64]bool{}
		lastFor := map[string]uint64{} // register -> its newest event here
		last := seg.From
		for _, e := range seg.Events {
			if e.RV <= last {
				bad("watch order: replica %d (listed at %d): event %s@%d arrived after version %d", seg.URL+1, seg.From, e.Key, e.RV, last)
			}
			last = e.RV
			if got[e.RV] {
				bad("watch order: replica %d: version %d delivered twice", seg.URL+1, e.RV)
			}
			got[e.RV] = true
			if e.RV > lastFor[e.Key] {
				lastFor[e.Key] = e.RV
			}
			if e.Value == "init" {
				continue
			}
			if key, ok := attempted[e.Value]; !ok || key != e.Key {
				bad("watch content: replica %d: event %s=%q@%d is nobody's write", seg.URL+1, e.Key, e.Value, e.RV)
			}
			if a, ok := acked[e.RV]; ok && (a.key != e.Key || a.value != e.Value) {
				bad("watch content: replica %d: version %d is %s=%q, its writer was told %s=%q", seg.URL+1, e.RV, e.Key, e.Value, a.key, a.value)
			}
		}
		lo := sort.Search(len(ackedRVs), func(i int) bool { return ackedRVs[i] > seg.From })
		for _, v := range ackedRVs[lo:] {
			if v > last {
				break
			}
			p.due++
			if got[v] {
				continue
			}
			a := acked[v]
			if lastFor[a.key] > v || newest[a.key] > last {
				p.coalesced++
				continue
			}
			bad("watch gap: replica %d (listed at %d, resumed %d times, last event %d) never delivered %s=%q@%d, and nothing newer for %s followed (its newest event here is %d, its newest version anywhere %d)",
				seg.URL+1, seg.From, seg.Resume, last, a.key, a.value, v, a.key, lastFor[a.key], newest[a.key])
		}
	}
	fmt.Print("watch")
	for u, p := range per {
		fmt.Printf("  replica %d: %d events (%d of %d acknowledged writes superseded before delivery), %d lists, %d resumes", u+1, p.events, p.coalesced, p.due, p.segs, p.resumes)
	}
	fmt.Println()
	return out
}
