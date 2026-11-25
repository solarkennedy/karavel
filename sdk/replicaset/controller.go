// Package replicaset is the ReplicaSet controller on the Karavel SDK:
// Tier B of docs/ARCHITECTURE.md §6a, the pod production path ported off
// HTTP. It is upstream's controller (pkg/controller/replicaset) in what
// it decides: which pods a ReplicaSet owns, adopts and releases, how
// many to create, which to delete first, what status to report. It
// differs in how it reads and writes:
//
//   - It reads from typed stores the SDK follower keeps current from the
//     watch ring in shared memory. No list, no watch stream.
//   - It writes a sync's pods as one staged batch: one round trip to the
//     gateway and one group commit, not one request per pod.
//   - It has no expectations. Upstream tracks the creates and deletes it
//     has issued because its informer lags its own writes by an unknown
//     amount; here a write returns a log index and the stores can be
//     waited on to reach it (Follower.WaitFor), so a sync never sees a
//     world older than its own last write.
//
// What a write skips by not passing through the apiserver is in
// docs/COMPATIBILITY.md §4.
package replicaset

import (
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/solarkennedy/karavel/sdk"
	"github.com/solarkennedy/karavel/sdk/kube"
)

type Options struct {
	// Burst is the most pods one sync creates or deletes (upstream's
	// burstReplicas, 500, is sized for one HTTP request per pod).
	Burst int
	// Workers sync ReplicaSets concurrently (one ReplicaSet is only ever
	// synced by one).
	Workers int
	// Events: record SuccessfulCreate / SuccessfulDelete, as upstream.
	Events bool
}

type Stats struct {
	Syncs, Created, Deleted, Adopted, Released atomic.Uint64
	StatusWrites, Conflicts, Batches, Errors   atomic.Uint64
}

type Controller struct {
	c    *sdk.Client
	f    *sdk.Follower
	opts Options

	rss  *sdk.Store[appsv1.ReplicaSet]
	pods *sdk.Store[corev1.Pod]
	nss  *sdk.Store[corev1.Namespace]

	mu sync.Mutex
	// Pods by the uid of their controller, and pods without one by
	// namespace (the candidates for adoption).
	owned   map[types.UID]map[string]*corev1.Pod
	orphans map[string]map[string]*corev1.Pod
	rsByUID map[types.UID]string
	rsByNS  map[string]map[string]struct{}
	events  map[types.UID]*bucket

	queue *queue
	seq   atomic.Uint64
	Stats Stats
}

// New registers the controller's stores with the follower. Start the
// follower, then Run.
func New(c *sdk.Client, f *sdk.Follower, opts Options) *Controller {
	if opts.Burst <= 0 {
		opts.Burst = 2000
	}
	if opts.Workers <= 0 {
		opts.Workers = 4
	}
	rc := &Controller{
		c: c, f: f, opts: opts,
		owned:   map[types.UID]map[string]*corev1.Pod{},
		orphans: map[string]map[string]*corev1.Pod{},
		rsByUID: map[types.UID]string{},
		rsByNS:  map[string]map[string]struct{}{},
		events:  map[types.UID]*bucket{},
		queue:   newQueue(),
	}
	rc.nss = sdk.NewStore(f, kube.Namespaces)
	rc.rss = sdk.NewStore(f, kube.ReplicaSets)
	rc.pods = sdk.NewStore(f, kube.Pods)
	rc.rss.OnChange(rc.onReplicaSet)
	rc.pods.OnChange(rc.onPod)
	return rc
}

// Run syncs until the follower fails.
func (rc *Controller) Run() error {
	for i := 0; i < rc.opts.Workers; i++ {
		go func() {
			for {
				key := rc.queue.get()
				if err := rc.sync(key); err != nil {
					rc.Stats.Errors.Add(1)
					d := rc.queue.backoff(key)
					log.Printf("sync %s: %v (again in %s)", key, err, d)
					rc.queue.addAfter(key, d)
				} else {
					rc.queue.forget(key)
				}
				rc.queue.done(key)
			}
		}()
	}
	return rc.f.WaitFor(^uint64(0))
}

func (rc *Controller) onReplicaSet(old, cur *appsv1.ReplicaSet) {
	rc.mu.Lock()
	if old != nil && (cur == nil || cur.UID != old.UID) {
		delete(rc.rsByUID, old.UID)
		delete(rc.events, old.UID)
		if cur == nil {
			delete(rc.rsByNS[old.Namespace], kube.Key(old.Namespace, old.Name))
		}
	}
	if cur != nil {
		key := kube.Key(cur.Namespace, cur.Name)
		rc.rsByUID[cur.UID] = key
		if rc.rsByNS[cur.Namespace] == nil {
			rc.rsByNS[cur.Namespace] = map[string]struct{}{}
		}
		rc.rsByNS[cur.Namespace][key] = struct{}{}
	}
	rc.mu.Unlock()
	if cur != nil {
		rc.queue.add(kube.Key(cur.Namespace, cur.Name))
	}
}

func (rc *Controller) onPod(old, cur *corev1.Pod) {
	var wake []string
	rc.mu.Lock()
	for _, p := range []*corev1.Pod{old, cur} {
		if p == nil {
			continue
		}
		key := kube.Key(p.Namespace, p.Name)
		ref := controllerOf(&p.ObjectMeta)
		var bucket map[string]*corev1.Pod
		if ref != nil {
			if bucket = rc.owned[ref.UID]; bucket == nil && p == cur {
				bucket = map[string]*corev1.Pod{}
				rc.owned[ref.UID] = bucket
			}
			if k, ok := rc.rsByUID[ref.UID]; ok {
				wake = append(wake, k)
			}
		} else {
			if bucket = rc.orphans[p.Namespace]; bucket == nil && p == cur {
				bucket = map[string]*corev1.Pod{}
				rc.orphans[p.Namespace] = bucket
			}
			// An orphan (or a pod just released) concerns every
			// ReplicaSet of its namespace that might select it.
			if len(p.Labels) > 0 {
				for k := range rc.rsByNS[p.Namespace] {
					wake = append(wake, k)
				}
			}
		}
		if p == old {
			delete(bucket, key)
			if ref != nil && len(bucket) == 0 {
				delete(rc.owned, ref.UID)
			}
		} else {
			bucket[key] = p
		}
	}
	rc.mu.Unlock()
	for _, k := range wake {
		rc.queue.add(k)
	}
}

func values(m map[string]*corev1.Pod) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, len(m))
	for _, p := range m {
		out = append(out, p)
	}
	return out
}

// write is one staged pod write and what to count if it lands.
type write struct {
	what string
	pod  string
}

func (rc *Controller) sync(key string) error {
	rs := rc.rss.Get(key)
	if rs == nil {
		return nil
	}
	rc.Stats.Syncs.Add(1)
	selector, err := metav1.LabelSelectorAsSelector(rs.Spec.Selector)
	if err != nil {
		return nil // an invalid selector matches nothing, as upstream
	}
	now := time.Now()

	rc.mu.Lock()
	owned := values(rc.owned[rs.UID])
	orphans := values(rc.orphans[rs.Namespace])
	var siblings []types.UID
	if owner := controllerOf(&rs.ObjectMeta); owner != nil {
		for k := range rc.rsByNS[rs.Namespace] {
			if o := rc.rss.Get(k); o != nil && o.UID != rs.UID {
				if oo := controllerOf(&o.ObjectMeta); oo != nil && oo.UID == owner.UID {
					siblings = append(siblings, o.UID)
				}
			}
		}
	}
	related := []*corev1.Pod{}
	for _, uid := range siblings {
		for _, p := range rc.owned[uid] {
			if isActive(p) {
				related = append(related, p)
			}
		}
	}
	rc.mu.Unlock()

	batch := rc.c.NewBatch()
	var writes []write
	var events []*corev1.Event
	stage := func(what string, p *corev1.Pod, expected uint64) error {
		if err := kube.PutPod(batch, p, expected); err != nil {
			return err
		}
		writes = append(writes, write{what, p.Name})
		return nil
	}

	// Claim: keep what is ours and matches, release what is ours and no
	// longer matches, adopt matching pods nobody controls.
	var active, terminating []*corev1.Pod
	for _, p := range owned {
		matches := selector.Matches(labels.Set(p.Labels))
		if isTerminating(p) && matches {
			terminating = append(terminating, p)
		}
		if !isActive(p) {
			continue
		}
		if matches {
			active = append(active, p)
			continue
		}
		if rs.DeletionTimestamp != nil {
			continue
		}
		released := p.DeepCopy()
		refs := released.OwnerReferences[:0]
		for _, r := range released.OwnerReferences {
			if r.UID != rs.UID {
				refs = append(refs, r)
			}
		}
		released.OwnerReferences = refs
		if err := stage("release", released, kube.RV(&p.ObjectMeta)); err != nil {
			return err
		}
	}
	if rs.DeletionTimestamp == nil && !selector.Empty() {
		for _, p := range orphans {
			if !isActive(p) || !selector.Matches(labels.Set(p.Labels)) {
				continue
			}
			adopted := p.DeepCopy()
			adopted.OwnerReferences = append(adopted.OwnerReferences, controllerRef(rs))
			if err := stage("adopt", adopted, kube.RV(&p.ObjectMeta)); err != nil {
				return err
			}
			active = append(active, p)
		}
	}

	// Manage: converge on spec.replicas.
	var manageErr error
	if rs.DeletionTimestamp == nil && rs.Spec.Replicas != nil {
		diff := len(active) - int(*rs.Spec.Replicas)
		switch {
		case diff < 0:
			if ns := rc.nss.Get(rs.Namespace); ns == nil || ns.DeletionTimestamp != nil {
				manageErr = fmt.Errorf("unable to create new content in namespace %s because it is being terminated", rs.Namespace)
				break
			}
			for i := 0; i < min(-diff, rc.opts.Burst); i++ {
				p := newPod(rs, now)
				if err := stage("create", p, 0); err != nil {
					return err
				}
				events = rc.event(events, rs, now, "SuccessfulCreate", "Created pod: "+p.Name)
			}
		case diff > 0:
			for _, p := range victims(active, append(related, active...), min(diff, rc.opts.Burst), now) {
				rc.stageDelete(batch, &writes, p, now)
				events = rc.event(events, rs, now, "SuccessfulDelete", "Deleted pod: "+p.Name)
			}
		}
	}

	if batch.Len() > 0 {
		// Events go last, so the first results are the pod writes'.
		for _, e := range events {
			_ = kube.PutEvent(batch, e)
		}
		results, err := batch.Commit()
		if err != nil {
			return err
		}
		rc.Stats.Batches.Add(1)
		var reached uint64
		for _, r := range results {
			if r.Status == sdk.OK && r.RV > reached {
				reached = r.RV
			}
		}
		for i, r := range results[:len(writes)] {
			what := writes[i].what
			switch {
			case r.Status == sdk.OK:
				switch what {
				case "create":
					rc.Stats.Created.Add(1)
				case "delete":
					rc.Stats.Deleted.Add(1)
				case "adopt":
					rc.Stats.Adopted.Add(1)
				case "release":
					rc.Stats.Released.Add(1)
				}
			case r.Status == sdk.NotFound && what != "create":
				// Already gone.
			default:
				// A name taken, or a pod that moved under us: the next
				// sync starts from the world as it is.
				rc.Stats.Conflicts.Add(1)
				if manageErr == nil && r.Status != sdk.Conflict && r.Status != sdk.Exists {
					manageErr = fmt.Errorf("%s of a pod: %s", what, r.Status)
				}
				rc.queue.add(key)
			}
		}
		// Read our own writes before this ReplicaSet is synced again.
		if err := rc.f.WaitFor(reached); err != nil {
			return err
		}
	}

	return rc.writeStatus(key, rs, selector, active, terminating, manageErr, now)
}

// stageDelete writes what a DELETE through the apiserver would: a pod
// that never reached a node and holds no finalizer goes at once; any
// other is marked, with its grace period, for its kubelet to finish.
func (rc *Controller) stageDelete(batch *sdk.Batch, writes *[]write, p *corev1.Pod, now time.Time) {
	rv := kube.RV(&p.ObjectMeta)
	if p.Spec.NodeName == "" && len(p.Finalizers) == 0 {
		kube.DeletePod(batch, p, rv)
		*writes = append(*writes, write{"delete", p.Name})
		return
	}
	grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
	if p.Spec.TerminationGracePeriodSeconds != nil {
		grace = *p.Spec.TerminationGracePeriodSeconds
	}
	if p.Spec.NodeName == "" {
		grace = 0
	}
	marked := p.DeepCopy()
	at := metav1.NewTime(now.Add(time.Duration(grace) * time.Second).Truncate(time.Second))
	marked.DeletionTimestamp = &at
	marked.DeletionGracePeriodSeconds = &grace
	if marked.Generation > 0 {
		marked.Generation++
	}
	_ = kube.PutPod(batch, marked, rv)
	*writes = append(*writes, write{"delete", p.Name})
}

func (rc *Controller) writeStatus(key string, rs *appsv1.ReplicaSet, selector labels.Selector,
	active, terminating []*corev1.Pod, manageErr error, now time.Time) error {
	st := rs.Status.DeepCopy()
	templateLabels := labels.Set(rs.Spec.Template.Labels).AsSelectorPreValidated()
	var fully, ready, available int32
	for _, p := range active {
		if templateLabels.Matches(labels.Set(p.Labels)) {
			fully++
		}
		if isReady(p) {
			ready++
			if isAvailable(p, rs.Spec.MinReadySeconds, now) {
				available++
			}
		}
	}
	term := int32(len(terminating))
	st.Replicas, st.FullyLabeledReplicas, st.ReadyReplicas, st.AvailableReplicas = int32(len(active)), fully, ready, available
	st.TerminatingReplicas = &term
	st.ObservedGeneration = rs.Generation
	conds := st.Conditions[:0:0]
	var failure *appsv1.ReplicaSetCondition
	for i := range st.Conditions {
		if st.Conditions[i].Type == appsv1.ReplicaSetReplicaFailure {
			failure = &st.Conditions[i]
		} else {
			conds = append(conds, st.Conditions[i])
		}
	}
	if manageErr != nil {
		reason := "FailedCreate"
		if rs.Spec.Replicas != nil && len(active) > int(*rs.Spec.Replicas) {
			reason = "FailedDelete"
		}
		if failure == nil {
			failure = &appsv1.ReplicaSetCondition{
				Type: appsv1.ReplicaSetReplicaFailure, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(now.Truncate(time.Second)),
				Reason:             reason, Message: manageErr.Error(),
			}
		}
		conds = append(conds, *failure)
	}
	st.Conditions = conds

	old := &rs.Status
	same := old.Replicas == st.Replicas && old.FullyLabeledReplicas == st.FullyLabeledReplicas &&
		old.ReadyReplicas == st.ReadyReplicas && old.AvailableReplicas == st.AvailableReplicas &&
		old.ObservedGeneration == st.ObservedGeneration &&
		old.TerminatingReplicas != nil && *old.TerminatingReplicas == term &&
		len(old.Conditions) == len(st.Conditions) && (failure != nil) == (manageErr != nil)
	if !same {
		updated := rs.DeepCopy()
		updated.Status = *st
		batch := rc.c.NewBatch()
		if err := kube.PutReplicaSet(batch, updated, kube.RV(&rs.ObjectMeta)); err != nil {
			return err
		}
		results, err := batch.Commit()
		if err != nil {
			return err
		}
		switch results[0].Status {
		case sdk.OK:
			rc.Stats.StatusWrites.Add(1)
			if err := rc.f.WaitFor(results[0].RV); err != nil {
				return err
			}
		case sdk.Conflict, sdk.NotFound:
			// The ReplicaSet moved; its change is already queued.
			rc.Stats.Conflicts.Add(1)
		default:
			return fmt.Errorf("status of %s: %s", key, results[0].Status)
		}
	}
	if manageErr != nil {
		return manageErr
	}
	if rs.Spec.MinReadySeconds > 0 && ready != available {
		rc.queue.addAfter(key, time.Duration(rs.Spec.MinReadySeconds)*time.Second)
	}
	return nil
}

// bucket is the event recorder's spam filter, as client-go applies it
// per involved object: a burst of 25, then one event per five minutes.
type bucket struct {
	tokens float64
	at     time.Time
}

func (rc *Controller) event(events []*corev1.Event, rs *appsv1.ReplicaSet, now time.Time, reason, message string) []*corev1.Event {
	if !rc.opts.Events {
		return events
	}
	rc.mu.Lock()
	b := rc.events[rs.UID]
	if b == nil {
		b = &bucket{tokens: 25, at: now}
		rc.events[rs.UID] = b
	}
	b.tokens = min(25, b.tokens+now.Sub(b.at).Seconds()/300)
	b.at = now
	ok := b.tokens >= 1
	if ok {
		b.tokens--
	}
	rc.mu.Unlock()
	if !ok {
		return events
	}
	t := metav1.NewTime(now.Truncate(time.Second))
	e := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fmt.Sprintf("%s.%x", rs.Name, uint64(now.UnixNano())+rc.seq.Add(1)),
			Namespace:         rs.Namespace,
			UID:               uuid.NewUUID(),
			CreationTimestamp: t,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind: "ReplicaSet", Namespace: rs.Namespace, Name: rs.Name, UID: rs.UID,
			APIVersion: "apps/v1", ResourceVersion: rs.ResourceVersion,
		},
		Reason: reason, Message: message, Type: corev1.EventTypeNormal,
		Source:         corev1.EventSource{Component: "replicaset-controller"},
		FirstTimestamp: t, LastTimestamp: t, Count: 1,
		ReportingController: "replicaset-controller",
	}
	return append(events, e)
}
