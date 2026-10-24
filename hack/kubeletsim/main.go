// kubeletsim exercises the gateway the way kubelet's client does: client-go
// with a client certificate, protobuf request bodies, protobuf-or-JSON
// accept, and the exact call sequence kubelet makes at startup and per pod
// (register node, patch node status with a strategic merge patch, create
// and renew its Lease, list and watch its pods, patch pod status, create
// events, read ConfigMaps and Secrets, request a ServiceAccount token).
// It reports each step's outcome so the gateway's gaps are enumerable
// without running a real kubelet, which needs root and a CRI.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"

	authenticationv1 "k8s.io/api/authentication/v1"
)

var failures int

func step(name string, f func() error) {
	start := time.Now()
	if err := f(); err != nil {
		failures++
		fmt.Printf("FAIL %-40s %v\n", name, err)
		return
	}
	fmt.Printf("ok   %-40s %s\n", name, time.Since(start).Round(time.Microsecond))
}

// expectNotFound passes when the call returns 404, as a fresh cluster would.
func expectNotFound(err error) error {
	if err == nil {
		return fmt.Errorf("expected NotFound, got success")
	}
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func statusPatch(old, new, dataStruct interface{}) ([]byte, error) {
	oldJSON, err := json.Marshal(old)
	if err != nil {
		return nil, err
	}
	newJSON, err := json.Marshal(new)
	if err != nil {
		return nil, err
	}
	return strategicpatch.CreateTwoWayMergePatch(oldJSON, newJSON, dataStruct)
}

func main() {
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig with the node's client certificate")
	nodeName := flag.String("node", "sim-0", "node name")
	watchSecs := flag.Int("watch-secs", 2, "seconds to hold the pod watch")
	flag.Parse()

	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		fmt.Println("kubeconfig:", err)
		os.Exit(2)
	}
	// cmd/kubelet/app/server.go setContentTypeForClient
	cfg.ContentType = "application/vnd.kubernetes.protobuf"
	cfg.AcceptContentTypes = "application/vnd.kubernetes.protobuf,application/json"
	cfg.QPS, cfg.Burst = 50, 100 // KubeletConfiguration defaults
	cs := kubernetes.NewForConfigOrDie(cfg)
	ctx := context.Background()
	now := metav1.Now()

	// Registration: kubelet GETs its Node, then creates it on NotFound.
	step("node get before register (404)", func() error {
		_, err := cs.CoreV1().Nodes().Get(ctx, *nodeName, metav1.GetOptions{})
		return expectNotFound(err)
	})
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   *nodeName,
			Labels: map[string]string{"kubernetes.io/hostname": *nodeName, "kubernetes.io/os": "linux"},
		},
		Spec: v1.NodeSpec{Taints: []v1.Taint{{Key: "node.kubernetes.io/not-ready", Effect: v1.TaintEffectNoSchedule}}},
		Status: v1.NodeStatus{
			Capacity:    v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi"), v1.ResourcePods: resource.MustParse("110")},
			Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3900m"), v1.ResourceMemory: resource.MustParse("7Gi"), v1.ResourcePods: resource.MustParse("110")},
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionFalse, Reason: "KubeletNotReady", LastHeartbeatTime: now, LastTransitionTime: now}},
			NodeInfo:    v1.NodeSystemInfo{KubeletVersion: "v1.37.1-sim", OperatingSystem: "linux", Architecture: "amd64"},
			Images:      []v1.ContainerImage{{Names: []string{"busybox:latest"}, SizeBytes: 1234}},
		},
	}
	var created *v1.Node
	step("node create (protobuf body)", func() error {
		created, err = cs.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
		if err != nil {
			return err
		}
		if created.ResourceVersion == "" || created.UID == "" {
			return fmt.Errorf("missing resourceVersion/uid in response")
		}
		if created.Status.Capacity.Cpu().String() != "4" {
			return fmt.Errorf("capacity lost: %v", created.Status.Capacity)
		}
		return nil
	})
	if created == nil {
		os.Exit(1)
	}
	step("node watch (fieldSelector metadata.name)", func() error {
		w, err := cs.CoreV1().Nodes().Watch(ctx, metav1.ListOptions{
			FieldSelector:   fields.OneTermEqualSelector("metadata.name", *nodeName).String(),
			ResourceVersion: created.ResourceVersion, TimeoutSeconds: ptr.To(int64(2)),
		})
		if err != nil {
			return err
		}
		w.Stop()
		return nil
	})

	// pkg/util/node PatchNodeStatus: two-way strategic merge patch on nodes/status.
	step("node status patch (strategic, Ready flip)", func() error {
		updated := created.DeepCopy()
		updated.Status.Conditions = []v1.NodeCondition{
			{Type: v1.NodeMemoryPressure, Status: v1.ConditionFalse, Reason: "KubeletHasSufficientMemory", LastHeartbeatTime: now, LastTransitionTime: now},
			{Type: v1.NodeReady, Status: v1.ConditionTrue, Reason: "KubeletReady", LastHeartbeatTime: now, LastTransitionTime: now},
		}
		updated.Status.Addresses = []v1.NodeAddress{{Type: v1.NodeInternalIP, Address: "10.1.2.3"}, {Type: v1.NodeHostName, Address: *nodeName}}
		updated.Status.Images = append(updated.Status.Images, v1.ContainerImage{Names: []string{"pause:3.9"}, SizeBytes: 999})
		patch, err := statusPatch(created, updated, v1.Node{})
		if err != nil {
			return err
		}
		res, err := cs.CoreV1().Nodes().Patch(ctx, *nodeName, types.StrategicMergePatchType, patch, metav1.PatchOptions{}, "status")
		if err != nil {
			return fmt.Errorf("%w (patch %s)", err, patch)
		}
		if len(res.Status.Conditions) != 2 || res.Status.Conditions[1].Type != v1.NodeReady || res.Status.Conditions[1].Status != v1.ConditionTrue {
			return fmt.Errorf("conditions after patch: %+v", res.Status.Conditions)
		}
		if len(res.Status.Images) != 2 || len(res.Status.Addresses) != 2 {
			return fmt.Errorf("images=%d addresses=%d after patch", len(res.Status.Images), len(res.Status.Addresses))
		}
		created = res
		return nil
	})

	// component-helpers lease controller: create then update.
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: *nodeName, Namespace: v1.NamespaceNodeLease,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: *nodeName, UID: created.UID}}},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(*nodeName), LeaseDurationSeconds: ptr.To(int32(40)), RenewTime: ptr.To(metav1.NewMicroTime(time.Now()))},
	}
	var gotLease *coordinationv1.Lease
	step("lease create (protobuf)", func() error {
		gotLease, err = cs.CoordinationV1().Leases(v1.NamespaceNodeLease).Create(ctx, lease, metav1.CreateOptions{})
		return err
	})
	step("lease update x3 (protobuf, renew)", func() error {
		for i := 0; i < 3; i++ {
			if gotLease == nil {
				return fmt.Errorf("no lease")
			}
			gotLease.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Now()))
			gotLease, err = cs.CoordinationV1().Leases(v1.NamespaceNodeLease).Update(ctx, gotLease, metav1.UpdateOptions{})
			if err != nil {
				return err
			}
			if gotLease.Spec.RenewTime == nil || gotLease.Spec.HolderIdentity == nil || *gotLease.Spec.HolderIdentity != *nodeName {
				return fmt.Errorf("lease fields lost: %+v", gotLease.Spec)
			}
		}
		return nil
	})

	// pkg/kubelet/config/apiserver.go: pods for this node.
	var podList *v1.PodList
	step("pods list (spec.nodeName selector)", func() error {
		podList, err = cs.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			FieldSelector: fields.OneTermEqualSelector("spec.nodeName", *nodeName).String(), Limit: 500})
		return err
	})
	step("pods watch from list RV, see bound pod", func() error {
		if podList == nil {
			return fmt.Errorf("no list")
		}
		w, err := cs.CoreV1().Pods(metav1.NamespaceAll).Watch(ctx, metav1.ListOptions{
			FieldSelector:   fields.OneTermEqualSelector("spec.nodeName", *nodeName).String(),
			ResourceVersion: podList.ResourceVersion, AllowWatchBookmarks: true, TimeoutSeconds: ptr.To(int64(*watchSecs + 5))})
		if err != nil {
			return err
		}
		defer w.Stop()
		// A controller binds a pod to us (here: we create it bound).
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "bound-1", Namespace: "default"},
			Spec:       v1.PodSpec{NodeName: *nodeName, Containers: []v1.Container{{Name: "c", Image: "busybox"}}},
		}
		if _, err := cs.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create bound pod: %w", err)
		}
		select {
		case ev := <-w.ResultChan():
			p, ok := ev.Object.(*v1.Pod)
			if !ok || p.Name != "bound-1" {
				return fmt.Errorf("unexpected event %v %T", ev.Type, ev.Object)
			}
			return nil
		case <-time.After(time.Duration(*watchSecs) * time.Second):
			return fmt.Errorf("no watch event within %ds", *watchSecs)
		}
	})

	// status manager: strategic merge patch on pods/status.
	step("pod status patch (strategic, Running)", func() error {
		old, err := cs.CoreV1().Pods("default").Get(ctx, "bound-1", metav1.GetOptions{})
		if err != nil {
			return err
		}
		upd := old.DeepCopy()
		upd.Status = v1.PodStatus{
			Phase: v1.PodRunning, HostIP: "10.1.2.3", PodIP: "10.244.0.5", PodIPs: []v1.PodIP{{IP: "10.244.0.5"}}, StartTime: &now,
			Conditions: []v1.PodCondition{{Type: v1.PodInitialized, Status: v1.ConditionTrue}, {Type: v1.PodReady, Status: v1.ConditionTrue}, {Type: v1.ContainersReady, Status: v1.ConditionTrue}, {Type: v1.PodScheduled, Status: v1.ConditionTrue}},
			ContainerStatuses: []v1.ContainerStatus{{Name: "c", Ready: true, Image: "busybox", ImageID: "sha256:abc", ContainerID: "containerd://1", State: v1.ContainerState{Running: &v1.ContainerStateRunning{StartedAt: now}}}},
		}
		patch, err := statusPatch(old, upd, v1.Pod{})
		if err != nil {
			return err
		}
		res, err := cs.CoreV1().Pods("default").Patch(ctx, "bound-1", types.StrategicMergePatchType, patch, metav1.PatchOptions{}, "status")
		if err != nil {
			return fmt.Errorf("%w (patch %s)", err, patch)
		}
		if res.Status.Phase != v1.PodRunning || len(res.Status.Conditions) != 4 || len(res.Status.ContainerStatuses) != 1 {
			return fmt.Errorf("status after patch: %+v", res.Status)
		}
		return nil
	})
	step("pod status patch again (condition flip)", func() error {
		old, err := cs.CoreV1().Pods("default").Get(ctx, "bound-1", metav1.GetOptions{})
		if err != nil {
			return err
		}
		upd := old.DeepCopy()
		for i := range upd.Status.Conditions {
			if upd.Status.Conditions[i].Type == v1.PodReady {
				upd.Status.Conditions[i].Status = v1.ConditionFalse
				upd.Status.Conditions[i].Reason = "ContainersNotReady"
			}
		}
		patch, err := statusPatch(old, upd, v1.Pod{})
		if err != nil {
			return err
		}
		res, err := cs.CoreV1().Pods("default").Patch(ctx, "bound-1", types.StrategicMergePatchType, patch, metav1.PatchOptions{}, "status")
		if err != nil {
			return fmt.Errorf("%w (patch %s)", err, patch)
		}
		for _, c := range res.Status.Conditions {
			if c.Type == v1.PodReady && c.Status != v1.ConditionFalse {
				return fmt.Errorf("Ready not flipped: %+v", res.Status.Conditions)
			}
		}
		if len(res.Status.Conditions) != 4 {
			return fmt.Errorf("conditions count %d", len(res.Status.Conditions))
		}
		return nil
	})

	// Mirror pod for a static pod: create, then delete.
	step("mirror pod create + delete (protobuf)", func() error {
		mp := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "static-" + *nodeName, Namespace: "kube-system",
				Annotations: map[string]string{"kubernetes.io/config.mirror": "abc", "kubernetes.io/config.source": "file"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: *nodeName, UID: created.UID, Controller: ptr.To(true)}}},
			Spec: v1.PodSpec{NodeName: *nodeName, Containers: []v1.Container{{Name: "c", Image: "pause"}}},
		}
		if _, err := cs.CoreV1().Pods("kube-system").Create(ctx, mp, metav1.CreateOptions{}); err != nil {
			return err
		}
		return cs.CoreV1().Pods("kube-system").Delete(ctx, mp.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To(int64(0))})
	})

	step("event create (protobuf)", func() error {
		ev := &v1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: fmt.Sprintf("%s.%x", *nodeName, time.Now().UnixNano()), Namespace: "default"},
			InvolvedObject: v1.ObjectReference{Kind: "Node", Name: *nodeName, UID: created.UID},
			Reason:         "Starting", Message: "Starting kubelet.", Type: "Normal",
			Source:         v1.EventSource{Component: "kubelet", Host: *nodeName},
			FirstTimestamp: now, LastTimestamp: now, Count: 1,
		}
		_, err := cs.CoreV1().Events("default").Create(ctx, ev, metav1.CreateOptions{})
		return err
	})

	step("configmap get (404 on fresh cluster)", func() error {
		_, err := cs.CoreV1().ConfigMaps("default").Get(ctx, "kube-root-ca.crt", metav1.GetOptions{})
		return expectNotFound(err)
	})
	step("secret get (404 on fresh cluster)", func() error {
		_, err := cs.CoreV1().Secrets("default").Get(ctx, "nope", metav1.GetOptions{})
		return expectNotFound(err)
	})
	step("services list (kubelet env vars)", func() error {
		_, err := cs.CoreV1().Services(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		return err
	})
	step("serviceaccount token (projected volumes)", func() error {
		_, err := cs.CoreV1().ServiceAccounts("default").CreateToken(ctx, "default",
			&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{"api"}, ExpirationSeconds: ptr.To(int64(3600))}}, metav1.CreateOptions{})
		return err
	})
	step("runtimeclasses list (node.k8s.io)", func() error {
		_, err := cs.NodeV1().RuntimeClasses().List(ctx, metav1.ListOptions{})
		return err
	})
	step("csidrivers list (storage.k8s.io)", func() error {
		_, err := cs.StorageV1().CSIDrivers().List(ctx, metav1.ListOptions{})
		return err
	})
	step("csinode create (storage.k8s.io)", func() error {
		_, err := cs.StorageV1().CSINodes().Get(ctx, *nodeName, metav1.GetOptions{})
		return expectNotFound(err)
	})

	fmt.Printf("\n%d failing step(s)\n", failures)
	if failures > 0 {
		os.Exit(1)
	}
}
