// driver runs the k8s-1M shape against any Kubernetes API server, stock
// or karavel-gateway, through client-go: creates the nodes (k8s-1M's
// make_nodes template, kwok-group labels), waits for every node to
// report Ready, measures the Lease renewal window, creates the pods
// (make_pods template, scheduled by whatever scheduler the control plane
// runs), and reports create→Ready and create→Running latencies and
// throughput as the kwok harness does, measured from the outside through
// watches so both sides are measured the same way.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
)

var (
	kubeconfig    = flag.String("kubeconfig", "", "admin kubeconfig")
	nodes         = flag.Int("nodes", 1000, "nodes to create")
	procs         = flag.Int("procs", 1, "kwok processes: node i gets label kwok-group=i%procs")
	pods          = flag.Int("pods", -1, "pods to create (default: one per node)")
	podsPerNode   = flag.Int("pods-per-node", 32, "node capacity.pods")
	schedulerName = flag.String("scheduler-name", "default-scheduler", "spec.schedulerName on the pods")
	heartbeatSecs = flag.Int("heartbeat-secs", 30, "lease window once all nodes are Ready")
	concurrency   = flag.Int("concurrency", 64, "parallel creates")
	timeoutSecs   = flag.Int("timeout-secs", 3600, "per phase")
	keep          = flag.Bool("keep", false, "leave nodes and pods in place")
	qps           = flag.Float64("qps", 20000, "client-go rate limit")
)

func main() {
	flag.Parse()
	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	cfg.ContentType = "application/vnd.kubernetes.protobuf"
	cfg.AcceptContentTypes = "application/vnd.kubernetes.protobuf,application/json"
	cfg.QPS, cfg.Burst = float32(*qps), int(*qps)*2
	cs := kubernetes.NewForConfigOrDie(cfg)
	ctx := context.Background()
	if *pods < 0 {
		*pods = *nodes
	}

	// Nodes: watch first so no Ready transition is missed, then create.
	readyAt := newTimes(*nodes)
	nodeReady := int64(0)
	stopNodes := watchNodes(ctx, cs, func(n *v1.Node) {
		if isReady(n) && readyAt.set(n.Name) {
			atomic.AddInt64(&nodeReady, 1)
		}
	})
	t0 := time.Now()
	createdNodes := parallel(*nodes, func(i int) error {
		readyAt.created(nodeName(i))
		_, err := cs.CoreV1().Nodes().Create(ctx, nodeTemplate(i, *procs, *podsPerNode), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	})
	nodeCreate := time.Since(t0)
	fmt.Fprintf(os.Stderr, "created %d nodes in %.2fs (%.0f/s), %d errors\n", *nodes, nodeCreate.Seconds(), float64(*nodes)/nodeCreate.Seconds(), createdNodes)
	readyTime, ok := waitFor("nodes Ready", int64(*nodes), &nodeReady, time.Duration(*timeoutSecs)*time.Second, t0)
	stopNodes()
	if !ok {
		os.Exit(1)
	}
	nodeLat := readyAt.percentiles()

	// Heartbeats: which Leases were renewed within the window (every node
	// renews every lease/4 s, so a window longer than that must see all).
	// The server-side rate is in the control plane's own metrics
	// (apiserver_request_total{resource="leases",verb="PUT"} on stock; the
	// gateway's lease_writes on Karavel).
	fmt.Fprintf(os.Stderr, "all %d nodes Ready after %.2fs; lease window %ds\n", *nodes, readyTime.Seconds(), *heartbeatSecs)
	renewBefore := leaseRenewTimes(ctx, cs)
	time.Sleep(time.Duration(*heartbeatSecs) * time.Second)
	renewAfter := leaseRenewTimes(ctx, cs)
	renewed := 0
	for name, t := range renewAfter {
		if b, ok := renewBefore[name]; !ok || t.After(b) {
			renewed++
		}
	}

	// Pods.
	runningAt := newTimes(*pods)
	boundAt := newTimes(*pods)
	podRunning := int64(0)
	podBound := int64(0)
	stopPods := watchPods(ctx, cs, func(p *v1.Pod) {
		if p.Spec.NodeName != "" && boundAt.set(p.Name) {
			atomic.AddInt64(&podBound, 1)
		}
		if p.Status.Phase == v1.PodRunning && runningAt.set(p.Name) {
			atomic.AddInt64(&podRunning, 1)
		}
	})
	t1 := time.Now()
	createdPods := parallel(*pods, func(i int) error {
		name := podName(i)
		runningAt.created(name)
		boundAt.created(name)
		_, err := cs.CoreV1().Pods("default").Create(ctx, podTemplate(i, *schedulerName), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	})
	podCreate := time.Since(t1)
	fmt.Fprintf(os.Stderr, "created %d pods in %.2fs (%.0f/s), %d errors\n", *pods, podCreate.Seconds(), float64(*pods)/podCreate.Seconds(), createdPods)
	runningTime, ok := waitFor("pods Running", int64(*pods), &podRunning, time.Duration(*timeoutSecs)*time.Second, t1)
	stopPods()
	podLat := runningAt.percentiles()
	bindLat := boundAt.percentiles()
	rate := runningAt.rates()

	fmt.Println()
	fmt.Printf("driver against %s: %d nodes in %d kwok group(s), %d pods, scheduler %q\n", cfg.Host, *nodes, *procs, *pods, *schedulerName)
	row := func(k string, v string) { fmt.Printf("%-40s %12s\n", k, v) }
	row("node create (s, client side)", fmt.Sprintf("%.2f", nodeCreate.Seconds()))
	row("nodes Ready after (s)", fmt.Sprintf("%.2f", readyTime.Seconds()))
	row("node create→Ready p50/p90/p99/max (ms)", nodeLat)
	row(fmt.Sprintf("leases renewed in %ds window", *heartbeatSecs), fmt.Sprintf("%d / %d", renewed, len(renewAfter)))
	row("pod create (s, client side)", fmt.Sprintf("%.2f", podCreate.Seconds()))
	row("pods bound", fmt.Sprintf("%d", atomic.LoadInt64(&podBound)))
	row("pods Running", fmt.Sprintf("%d", atomic.LoadInt64(&podRunning)))
	if ok {
		row("all pods Running after (s)", fmt.Sprintf("%.2f", runningTime.Seconds()))
		row("pods Running/s over run", fmt.Sprintf("%.0f", float64(*pods)/runningTime.Seconds()))
	}
	row("pods Running/s p50/p90/p99 (1 s buckets)", rate)
	row("pod create→bound p50/p90/p99/max (ms)", bindLat)
	row("pod create→Running p50/p90/p99/max (ms)", podLat)

	if !*keep {
		fmt.Fprintln(os.Stderr, "deleting pods and nodes")
		parallel(*pods, func(i int) error {
			err := cs.CoreV1().Pods("default").Delete(ctx, podName(i), metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		})
		parallel(*nodes, func(i int) error {
			err := cs.CoreV1().Nodes().Delete(ctx, nodeName(i), metav1.DeleteOptions{})
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		})
	}
	if !ok {
		os.Exit(1)
	}
}

func nodeName(i int) string { return fmt.Sprintf("kwok-node-%d", i) }
func podName(i int) string  { return fmt.Sprintf("res-%d", i) }

// k8s-1M make_nodes template (research/k8s-1m kwok simulator reference.md).
func nodeTemplate(i, procs, podsPerNode int) *v1.Node {
	name := nodeName(i)
	q := func(s string) resource.Quantity { return resource.MustParse(s) }
	caps := v1.ResourceList{
		v1.ResourceCPU:    q("32"),
		v1.ResourceMemory: q("256Gi"),
		v1.ResourcePods:   q(fmt.Sprint(podsPerNode)),
	}
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Annotations: map[string]string{
				"node.alpha.kubernetes.io/ttl": "300",
				"kwok.x-k8s.io/node":           "fake",
			},
			Labels: map[string]string{
				"kubernetes.io/arch":          "amd64",
				"kubernetes.io/os":            "linux",
				"kubernetes.io/hostname":      name,
				"kubernetes.io/role":          "agent",
				"beta.kubernetes.io/arch":     "amd64",
				"beta.kubernetes.io/os":       "linux",
				"node-role.kubernetes.io/agent": "",
				"type":                        "kwok",
				"kwok-group":                  fmt.Sprint(i % procs),
			},
		},
		Spec: v1.NodeSpec{
			Taints: []v1.Taint{{Key: "kwok.x-k8s.io/node", Value: "fake", Effect: v1.TaintEffectNoSchedule}},
		},
		Status: v1.NodeStatus{
			Capacity:    caps,
			Allocatable: caps,
			NodeInfo: v1.NodeSystemInfo{
				Architecture: "amd64", OperatingSystem: "linux",
				KubeletVersion: "fake", KubeProxyVersion: "fake",
			},
			Phase: v1.NodeRunning,
		},
	}
}

// k8s-1M make_pods template, minus the ownerReference chain.
func podTemplate(i int, scheduler string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName(i), Namespace: "default",
			Labels: map[string]string{"app": "busybox"},
		},
		Spec: v1.PodSpec{
			SchedulerName:                 scheduler,
			TerminationGracePeriodSeconds: ptr.To[int64](1),
			Tolerations: []v1.Toleration{
				{Key: "kwok.x-k8s.io/node", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule},
				{Key: "node.kubernetes.io/not-ready", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule},
				{Key: "node.kubernetes.io/not-ready", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoExecute},
			},
			Containers: []v1.Container{{
				Name: "busybox", Image: "gcr.io/google-containers/busybox",
				Command: []string{"sleep", "99999"},
			}},
		},
	}
}

func isReady(n *v1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == v1.NodeReady {
			return c.Status == v1.ConditionTrue
		}
	}
	return false
}

func parallel(n int, f func(i int) error) int {
	var wg sync.WaitGroup
	var errs int64
	next := int64(-1)
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(atomic.AddInt64(&next, 1))
				if i >= n {
					return
				}
				if err := f(i); err != nil {
					if atomic.AddInt64(&errs, 1) <= 5 {
						fmt.Fprintf(os.Stderr, "  %v\n", err)
					}
				}
			}
		}()
	}
	wg.Wait()
	return int(errs)
}

func waitFor(what string, want int64, got *int64, timeout time.Duration, since time.Time) (time.Duration, bool) {
	deadline := time.Now().Add(timeout)
	last := time.Now()
	for {
		g := atomic.LoadInt64(got)
		if g >= want {
			return time.Since(since), true
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "timeout: %d/%d %s after %s\n", g, want, what, time.Since(since))
			return time.Since(since), false
		}
		if time.Since(last) >= 2*time.Second {
			last = time.Now()
			fmt.Fprintf(os.Stderr, "%7.1fs %s: %d/%d\n", time.Since(since).Seconds(), what, g, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// times records creation and first-transition instants per object.
type times struct {
	mu   sync.Mutex
	c    map[string]time.Time
	done map[string]time.Time
}

func newTimes(n int) *times {
	return &times{c: make(map[string]time.Time, n), done: make(map[string]time.Time, n)}
}
func (t *times) created(name string) {
	t.mu.Lock()
	t.c[name] = time.Now()
	t.mu.Unlock()
}
func (t *times) set(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.done[name]; ok {
		return false
	}
	t.done[name] = time.Now()
	return true
}
func (t *times) percentiles() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ms []float64
	for name, d := range t.done {
		if c, ok := t.c[name]; ok {
			ms = append(ms, d.Sub(c).Seconds()*1000)
		}
	}
	if len(ms) == 0 {
		return "n/a"
	}
	sort.Float64s(ms)
	p := func(q float64) float64 { return ms[int(float64(len(ms)-1)*q)] }
	return fmt.Sprintf("%.0f/%.0f/%.0f/%.0f", p(0.5), p(0.9), p(0.99), ms[len(ms)-1])
}

// rates: transitions per second in 1 s buckets, p50/p90/p99 over buckets.
func (t *times) rates() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.done) == 0 {
		return "n/a"
	}
	var first time.Time
	for _, d := range t.done {
		if first.IsZero() || d.Before(first) {
			first = d
		}
	}
	buckets := map[int]int{}
	for _, d := range t.done {
		buckets[int(d.Sub(first).Seconds())]++
	}
	var v []int
	for _, n := range buckets {
		v = append(v, n)
	}
	sort.Ints(v)
	p := func(q float64) int { return v[int(float64(len(v)-1)*q)] }
	return fmt.Sprintf("%d/%d/%d", p(0.5), p(0.9), p(0.99))
}

func leaseRenewTimes(ctx context.Context, cs *kubernetes.Clientset) map[string]time.Time {
	out := map[string]time.Time{}
	cont := ""
	for {
		l, err := cs.CoordinationV1().Leases("kube-node-lease").List(ctx, metav1.ListOptions{Limit: 10000, Continue: cont})
		if err != nil {
			fmt.Fprintf(os.Stderr, "list leases: %v\n", err)
			return out
		}
		for _, x := range l.Items {
			if strings.HasPrefix(x.Name, "kwok-node-") && x.Spec.RenewTime != nil {
				out[x.Name] = x.Spec.RenewTime.Time
			}
		}
		cont = l.Continue
		if cont == "" {
			return out
		}
	}
}

// A plain reflector-less watch loop: list, then watch from the list's
// version; on a Gone, relist. Both sides send bookmarks or not; neither
// is needed for counting transitions.
func watchLoop(ctx context.Context, list func(opts metav1.ListOptions) (runtime.Object, string, error), w func(opts metav1.ListOptions) (watch.Interface, error), on func(runtime.Object)) func() {
	stop := make(chan struct{})
	go func() {
		rv := ""
		for {
			select {
			case <-stop:
				return
			default:
			}
			if rv == "" {
				obj, v, err := list(metav1.ListOptions{})
				if err != nil {
					time.Sleep(time.Second)
					continue
				}
				items, _ := meta.ExtractList(obj)
				for _, it := range items {
					on(it)
				}
				rv = v
			}
			wi, err := w(metav1.ListOptions{ResourceVersion: rv, AllowWatchBookmarks: true})
			if err != nil {
				rv = ""
				time.Sleep(time.Second)
				continue
			}
			for ev := range wi.ResultChan() {
				switch ev.Type {
				case watch.Added, watch.Modified:
					on(ev.Object)
					if m, err := meta.Accessor(ev.Object); err == nil {
						rv = m.GetResourceVersion()
					}
				case watch.Bookmark:
					if m, err := meta.Accessor(ev.Object); err == nil {
						rv = m.GetResourceVersion()
					}
				case watch.Error:
					rv = ""
				}
			}
			wi.Stop()
		}
	}()
	return func() { close(stop) }
}

func watchNodes(ctx context.Context, cs *kubernetes.Clientset, on func(*v1.Node)) func() {
	return watchLoop(ctx,
		func(o metav1.ListOptions) (runtime.Object, string, error) {
			l, err := cs.CoreV1().Nodes().List(ctx, o)
			if err != nil {
				return nil, "", err
			}
			return l, l.ResourceVersion, nil
		},
		func(o metav1.ListOptions) (watch.Interface, error) { return cs.CoreV1().Nodes().Watch(ctx, o) },
		func(o runtime.Object) {
			if n, ok := o.(*v1.Node); ok {
				on(n)
			}
		})
}

func watchPods(ctx context.Context, cs *kubernetes.Clientset, on func(*v1.Pod)) func() {
	return watchLoop(ctx,
		func(o metav1.ListOptions) (runtime.Object, string, error) {
			l, err := cs.CoreV1().Pods("default").List(ctx, o)
			if err != nil {
				return nil, "", err
			}
			return l, l.ResourceVersion, nil
		},
		func(o metav1.ListOptions) (watch.Interface, error) { return cs.CoreV1().Pods("default").Watch(ctx, o) },
		func(o runtime.Object) {
			if p, ok := o.(*v1.Pod); ok {
				on(p)
			}
		})
}
