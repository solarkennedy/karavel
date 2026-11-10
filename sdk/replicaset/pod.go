package replicaset

import (
	"math"
	"sort"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/uuid"
)

// What follows the template into a pod is what the apiserver would have
// added on the way in. A Tier B controller is a proposer (ARCHITECTURE
// §4): it writes the outcome, so the defaults and the admission plugins
// that shape every pod are applied here, in the order the apiserver
// applies them. The pod template was defaulted when the ReplicaSet was
// stored, so the spec's own defaults are already in it. Not reproduced:
// see docs/COMPATIBILITY.md §4 (quota, limit ranges, webhooks and
// policies, pod security, priority classes).

const (
	tokenMountPath   = "/var/run/secrets/kubernetes.io/serviceaccount"
	tokenVolumeBase  = "kube-api-access-"
	tokenExpiration  = int64(3607)
	defaultSA        = "default"
	defaultTolerate  = int64(300)
	maxGeneratedBase = 63 - 5
)

func controllerRef(rs *appsv1.ReplicaSet) metav1.OwnerReference {
	t := true
	return metav1.OwnerReference{
		APIVersion:         "apps/v1",
		Kind:               "ReplicaSet",
		Name:               rs.Name,
		UID:                rs.UID,
		Controller:         &t,
		BlockOwnerDeletion: &t,
	}
}

func copyMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// newPod is the pod the apiserver would have stored for a create from
// the ReplicaSet's template.
func newPod(rs *appsv1.ReplicaSet, now time.Time) *corev1.Pod {
	t := &rs.Spec.Template
	base := rs.Name + "-"
	if len(base) > maxGeneratedBase {
		base = base[:maxGeneratedBase]
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              base + utilrand.String(5),
			GenerateName:      rs.Name + "-",
			Namespace:         rs.Namespace,
			UID:               uuid.NewUUID(),
			Generation:        1,
			CreationTimestamp: metav1.NewTime(now.Truncate(time.Second)),
			Labels:            copyMap(t.Labels),
			Annotations:       copyMap(t.Annotations),
			Finalizers:        append([]string(nil), t.Finalizers...),
			OwnerReferences:   []metav1.OwnerReference{controllerRef(rs)},
		},
	}
	t.Spec.DeepCopyInto(&pod.Spec)
	admit(pod)
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending, QOSClass: qosClass(&pod.Spec)}
	return pod
}

// admit applies the mutating admission plugins every pod passes: the
// service account and its token volume (ServiceAccount), the not-ready
// and unreachable tolerations (DefaultTolerationSeconds), and the
// priority of a pod without a class (Priority).
func admit(pod *corev1.Pod) {
	s := &pod.Spec
	if s.ServiceAccountName == "" {
		s.ServiceAccountName = defaultSA
	}
	s.DeprecatedServiceAccount = s.ServiceAccountName
	if s.AutomountServiceAccountToken == nil || *s.AutomountServiceAccountToken {
		mountToken(s)
	}
	for _, key := range []string{corev1.TaintNodeNotReady, corev1.TaintNodeUnreachable} {
		tolerated := false
		for _, t := range s.Tolerations {
			if (t.Key == key || (t.Key == "" && t.Operator == corev1.TolerationOpExists)) &&
				(t.Effect == corev1.TaintEffectNoExecute || t.Effect == "") {
				tolerated = true
			}
		}
		if !tolerated {
			secs := defaultTolerate
			s.Tolerations = append(s.Tolerations, corev1.Toleration{
				Key: key, Operator: corev1.TolerationOpExists,
				Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &secs,
			})
		}
	}
	if s.PriorityClassName == "" && s.Priority == nil {
		zero := int32(0)
		s.Priority = &zero
	}
	if s.PreemptionPolicy == nil {
		p := corev1.PreemptLowerPriority
		s.PreemptionPolicy = &p
	}
}

func mountToken(s *corev1.PodSpec) {
	name := ""
	for _, v := range s.Volumes {
		if len(v.Name) > len(tokenVolumeBase) && v.Name[:len(tokenVolumeBase)] == tokenVolumeBase {
			name = v.Name
		}
	}
	needed := false
	mount := func(cs []corev1.Container) {
		for i := range cs {
			has := false
			for _, m := range cs[i].VolumeMounts {
				if m.MountPath == tokenMountPath {
					has = true
				}
			}
			if has {
				continue
			}
			if name == "" {
				name = tokenVolumeBase + utilrand.String(5)
			}
			needed = true
			cs[i].VolumeMounts = append(cs[i].VolumeMounts, corev1.VolumeMount{
				Name: name, ReadOnly: true, MountPath: tokenMountPath,
			})
		}
	}
	mount(s.InitContainers)
	mount(s.Containers)
	if !needed {
		return
	}
	for _, v := range s.Volumes {
		if v.Name == name {
			return
		}
	}
	exp, mode := tokenExpiration, int32(0o644)
	s.Volumes = append(s.Volumes, corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			DefaultMode: &mode,
			Sources: []corev1.VolumeProjection{
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{ExpirationSeconds: &exp, Path: "token"}},
				{ConfigMap: &corev1.ConfigMapProjection{
					LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}},
				}},
				{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{{
					Path:     "namespace",
					FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.namespace"},
				}}}},
			},
		}},
	})
}

// qosClass is upstream's ComputePodQOS over container cpu and memory.
func qosClass(s *corev1.PodSpec) corev1.PodQOSClass {
	requests, limits := corev1.ResourceList{}, corev1.ResourceList{}
	guaranteed := true
	add := func(into corev1.ResourceList, name corev1.ResourceName, q resource.Quantity) {
		sum := into[name]
		sum.Add(q)
		into[name] = sum
	}
	all := append(append([]corev1.Container{}, s.InitContainers...), s.Containers...)
	for _, c := range all {
		for name, q := range c.Resources.Requests {
			if (name == corev1.ResourceCPU || name == corev1.ResourceMemory) && q.Sign() > 0 {
				add(requests, name, q)
			}
		}
		found := 0
		for name, q := range c.Resources.Limits {
			if (name == corev1.ResourceCPU || name == corev1.ResourceMemory) && q.Sign() > 0 {
				found++
				add(limits, name, q)
			}
		}
		if found != 2 {
			guaranteed = false
		}
	}
	if len(requests) == 0 && len(limits) == 0 {
		return corev1.PodQOSBestEffort
	}
	if guaranteed {
		for name, req := range requests {
			if lim, ok := limits[name]; !ok || lim.Cmp(req) != 0 {
				guaranteed = false
			}
		}
	}
	if guaranteed && len(requests) == len(limits) {
		return corev1.PodQOSGuaranteed
	}
	return corev1.PodQOSBurstable
}

func isActive(p *corev1.Pod) bool {
	return p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed && p.DeletionTimestamp == nil
}

func isTerminating(p *corev1.Pod) bool {
	return p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed && p.DeletionTimestamp != nil
}

func readyCondition(p *corev1.Pod) *corev1.PodCondition {
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == corev1.PodReady {
			return &p.Status.Conditions[i]
		}
	}
	return nil
}

func isReady(p *corev1.Pod) bool {
	c := readyCondition(p)
	return c != nil && c.Status == corev1.ConditionTrue
}

func isAvailable(p *corev1.Pod, minReadySeconds int32, now time.Time) bool {
	c := readyCondition(p)
	if c == nil || c.Status != corev1.ConditionTrue {
		return false
	}
	if minReadySeconds == 0 {
		return true
	}
	min := time.Duration(minReadySeconds) * time.Second
	return !c.LastTransitionTime.IsZero() && c.LastTransitionTime.Add(min).Before(now)
}

func controllerOf(m *metav1.ObjectMeta) *metav1.OwnerReference {
	for i := range m.OwnerReferences {
		if c := m.OwnerReferences[i].Controller; c != nil && *c {
			return &m.OwnerReferences[i]
		}
	}
	return nil
}

// Which pods go first on a scale-down: upstream's ActivePodsWithRanks.
// Unscheduled before scheduled, pending before running, not ready before
// ready, lower deletion cost first, pods doubled up on a node first,
// ready for less time first, more restarts first, newer first (the two
// ages compared on a logarithmic scale).
type ranked struct {
	pods []*corev1.Pod
	rank []int
	now  time.Time
}

func (r ranked) Len() int { return len(r.pods) }
func (r ranked) Swap(i, j int) {
	r.pods[i], r.pods[j] = r.pods[j], r.pods[i]
	r.rank[i], r.rank[j] = r.rank[j], r.rank[i]
}

func phaseOrder(p corev1.PodPhase) int {
	switch p {
	case corev1.PodPending:
		return 0
	case corev1.PodUnknown:
		return 1
	}
	return 2
}

func deletionCost(p *corev1.Pod) int32 {
	v, err := strconv.ParseInt(p.Annotations[corev1.PodDeletionCost], 10, 32)
	if err != nil {
		return 0
	}
	return int32(v)
}

func logRankDiff(t1, t2 metav1.Time, now time.Time) int64 {
	d1, d2 := now.Sub(t1.Time), now.Sub(t2.Time)
	r1, r2 := int64(-1), int64(-1)
	if d1 > 0 {
		r1 = int64(math.Log2(float64(d1)))
	}
	if d2 > 0 {
		r2 = int64(math.Log2(float64(d2)))
	}
	return r1 - r2
}

func restarts(p *corev1.Pod) int {
	max := 0
	for _, c := range p.Status.ContainerStatuses {
		if int(c.RestartCount) > max {
			max = int(c.RestartCount)
		}
	}
	return max
}

func (r ranked) Less(i, j int) bool {
	a, b := r.pods[i], r.pods[j]
	if (a.Spec.NodeName == "") != (b.Spec.NodeName == "") {
		return a.Spec.NodeName == ""
	}
	if pa, pb := phaseOrder(a.Status.Phase), phaseOrder(b.Status.Phase); pa != pb {
		return pa < pb
	}
	ra, rb := isReady(a), isReady(b)
	if ra != rb {
		return !ra
	}
	if ca, cb := deletionCost(a), deletionCost(b); ca != cb {
		return ca < cb
	}
	if r.rank[i] != r.rank[j] {
		return r.rank[i] > r.rank[j]
	}
	if ra && rb {
		ta, tb := readyCondition(a).LastTransitionTime, readyCondition(b).LastTransitionTime
		if !ta.Equal(&tb) {
			if d := logRankDiff(ta, tb, r.now); d != 0 {
				return d < 0
			}
		}
	}
	if xa, xb := restarts(a), restarts(b); xa != xb {
		return xa > xb
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		if d := logRankDiff(a.CreationTimestamp, b.CreationTimestamp, r.now); d != 0 {
			return d < 0
		}
	}
	return false
}

// victims picks n of the active pods to delete. related is every active
// pod of the ReplicaSets under the same owner, for the per-node counts.
func victims(active, related []*corev1.Pod, n int, now time.Time) []*corev1.Pod {
	if n >= len(active) {
		return active
	}
	perNode := map[string]int{}
	for _, p := range related {
		if p.Spec.NodeName != "" {
			perNode[p.Spec.NodeName]++
		}
	}
	r := ranked{pods: append([]*corev1.Pod(nil), active...), rank: make([]int, len(active)), now: now}
	for i, p := range r.pods {
		r.rank[i] = perNode[p.Spec.NodeName]
	}
	sort.Stable(r)
	return r.pods[:n]
}
