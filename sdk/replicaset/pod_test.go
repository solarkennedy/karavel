package replicaset

import (
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func container(req, lim corev1.ResourceList) corev1.Container {
	return corev1.Container{Name: "c", Resources: corev1.ResourceRequirements{Requests: req, Limits: lim}}
}

func rl(cpu, mem string) corev1.ResourceList {
	out := corev1.ResourceList{}
	if cpu != "" {
		out[corev1.ResourceCPU] = resource.MustParse(cpu)
	}
	if mem != "" {
		out[corev1.ResourceMemory] = resource.MustParse(mem)
	}
	return out
}

func TestQOS(t *testing.T) {
	for _, tc := range []struct {
		name string
		cs   []corev1.Container
		want corev1.PodQOSClass
	}{
		{"none", []corev1.Container{container(nil, nil)}, corev1.PodQOSBestEffort},
		{"requests only", []corev1.Container{container(rl("100m", ""), nil)}, corev1.PodQOSBurstable},
		{"equal", []corev1.Container{container(rl("1", "1Gi"), rl("1", "1Gi"))}, corev1.PodQOSGuaranteed},
		{"limits above requests", []corev1.Container{container(rl("1", "1Gi"), rl("2", "1Gi"))}, corev1.PodQOSBurstable},
		{"one container unbounded", []corev1.Container{container(rl("1", "1Gi"), rl("1", "1Gi")), container(nil, nil)}, corev1.PodQOSBurstable},
	} {
		if got := qosClass(&corev1.PodSpec{Containers: tc.cs}); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestNewPod(t *testing.T) {
	no := false
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "ns", UID: "rs-uid"},
		Spec: appsv1.ReplicaSetSpec{Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
			Spec: corev1.PodSpec{
				Containers:  []corev1.Container{{Name: "a"}, {Name: "b"}},
				Tolerations: []corev1.Toleration{{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists}},
			},
		}},
	}
	p := newPod(rs, time.Now())
	if p.Namespace != "ns" || len(p.Name) != len("web-")+5 || p.GenerateName != "web-" || p.UID == "" {
		t.Fatalf("metadata: %+v", p.ObjectMeta)
	}
	if ref := controllerOf(&p.ObjectMeta); ref == nil || ref.UID != "rs-uid" || !*ref.BlockOwnerDeletion {
		t.Fatalf("owner: %+v", p.OwnerReferences)
	}
	if p.Spec.ServiceAccountName != "default" || len(p.Spec.Volumes) != 1 {
		t.Fatalf("service account: %q, %d volumes", p.Spec.ServiceAccountName, len(p.Spec.Volumes))
	}
	for _, c := range p.Spec.Containers {
		if len(c.VolumeMounts) != 1 || c.VolumeMounts[0].Name != p.Spec.Volumes[0].Name {
			t.Fatalf("token mount: %+v", c.VolumeMounts)
		}
	}
	// The template's own not-ready toleration stands; unreachable is added.
	if len(p.Spec.Tolerations) != 2 || p.Spec.Tolerations[1].Key != corev1.TaintNodeUnreachable {
		t.Fatalf("tolerations: %+v", p.Spec.Tolerations)
	}
	if *p.Spec.Priority != 0 || p.Status.Phase != corev1.PodPending || p.Status.QOSClass != corev1.PodQOSBestEffort {
		t.Fatalf("priority/status: %+v", p.Status)
	}
	// The template is not aliased.
	p.Labels["x"] = "y"
	p.Spec.Containers[0].Name = "changed"
	if len(rs.Spec.Template.Labels) != 1 || rs.Spec.Template.Spec.Containers[0].Name != "a" {
		t.Fatal("pod shares the template")
	}
	rs.Spec.Template.Spec.AutomountServiceAccountToken = &no
	if q := newPod(rs, time.Now()); len(q.Spec.Volumes) != 0 {
		t.Fatal("token mounted against automountServiceAccountToken: false")
	}
}

func TestVictims(t *testing.T) {
	now := time.Now()
	pod := func(name, node string, phase corev1.PodPhase, ready bool, age time.Duration) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))}}
		p.Spec.NodeName = node
		p.Status.Phase = phase
		if ready {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now.Add(-age))}}
		}
		return p
	}
	old := pod("old", "n1", corev1.PodRunning, true, 10*time.Hour)
	young := pod("young", "n2", corev1.PodRunning, true, time.Minute)
	doubled := pod("doubled", "n1", corev1.PodRunning, true, 10*time.Hour)
	notReady := pod("not-ready", "n3", corev1.PodRunning, false, time.Hour)
	pending := pod("pending", "n4", corev1.PodPending, false, time.Hour)
	unscheduled := pod("unscheduled", "", corev1.PodPending, false, time.Hour)
	costly := pod("cheap", "n5", corev1.PodRunning, true, 10*time.Hour)
	costly.Annotations = map[string]string{corev1.PodDeletionCost: "-10"}
	all := []*corev1.Pod{old, young, doubled, notReady, pending, unscheduled, costly}
	var got []string
	for _, p := range victims(all, all, 6, now) {
		got = append(got, p.Name)
	}
	// n1 holds two, so its pods rank above the lone young one; of those
	// two, order is stable.
	want := []string{"unscheduled", "pending", "not-ready", "cheap", "old", "doubled"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order %v, want %v", got, want)
		}
	}
}

func TestQueue(t *testing.T) {
	q := newQueue()
	q.add("a")
	q.add("a")
	q.add("b")
	if k := q.get(); k != "a" {
		t.Fatal(k)
	}
	q.add("a") // while processing: queued again only when done
	if k := q.get(); k != "b" {
		t.Fatal(k)
	}
	q.done("b")
	q.done("a")
	if k := q.get(); k != "a" {
		t.Fatal(k)
	}
	if d1, d2 := q.backoff("a"), q.backoff("a"); d2 != 2*d1 {
		t.Fatal(d1, d2)
	}
}
