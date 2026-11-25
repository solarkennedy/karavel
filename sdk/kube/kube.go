// Package kube maps Kubernetes API types onto the SDK door: the
// gateway's kind codes, the stored encodings, and the keys.
//
// The store holds what the apiserver's etcd would (crates/karavel-gateway
// src/etcd.rs): for the kinds the gateway serves itself (Pod, Node,
// Namespace, Event, ...) the bare protobuf message, for everything else
// the apiserver's stored bytes under their etcd key, which for built-in
// types is the protobuf message in the `k8s\0` envelope. Either way the
// stored object has no resourceVersion; it is the log index.
package kube

import (
	"bytes"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/solarkennedy/karavel/sdk"
)

// Kind codes (crates/karavel-gateway/src/store.rs kind_code: Pod, Node
// and the opaque kind have codes of their own, the rest are 16 + their
// position in KINDS).
const (
	KindPod       uint8 = 1
	KindNode      uint8 = 2
	KindOpaque    uint8 = 4
	KindEvent     uint8 = 16 + 3
	KindNamespace uint8 = 16 + 4
)

var magic = []byte("k8s\x00")

// Envelope wraps a message the way the apiserver stores it.
func Envelope(apiVersion, kind string, raw []byte) ([]byte, error) {
	u := runtime.Unknown{
		TypeMeta: runtime.TypeMeta{APIVersion: apiVersion, Kind: kind},
		Raw:      raw,
	}
	b, err := u.Marshal()
	if err != nil {
		return nil, err
	}
	return append(append(make([]byte, 0, len(b)+4), magic...), b...), nil
}

// OpenEnvelope returns the type and the message of stored bytes.
func OpenEnvelope(b []byte) (apiVersion, kind string, raw []byte, ok bool) {
	if !bytes.HasPrefix(b, magic) {
		return "", "", nil, false
	}
	var u runtime.Unknown
	if err := u.Unmarshal(b[4:]); err != nil {
		return "", "", nil, false
	}
	return u.APIVersion, u.Kind, u.Raw, true
}

func key(m *metav1.ObjectMeta) string {
	if m.Namespace == "" {
		return m.Name
	}
	return m.Namespace + "/" + m.Name
}

// Key is an object's "namespace/name".
func Key(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "/" + name
}

func rvString(rv uint64) string { return strconv.FormatUint(rv, 10) }

// RV parses a resourceVersion set by a codec here.
func RV(m *metav1.ObjectMeta) uint64 {
	v, _ := strconv.ParseUint(m.ResourceVersion, 10, 64)
	return v
}

// Pods is the codec for pods.
var Pods = sdk.Codec[corev1.Pod]{
	Kind: KindPod,
	Decode: func(b []byte, rv uint64) (*corev1.Pod, error) {
		p := &corev1.Pod{}
		if err := p.Unmarshal(b); err != nil {
			return nil, err
		}
		p.ResourceVersion = rvString(rv)
		return p, nil
	},
	Key: func(p *corev1.Pod) string { return key(&p.ObjectMeta) },
}

// Namespaces is the codec for namespaces.
var Namespaces = sdk.Codec[corev1.Namespace]{
	Kind: KindNamespace,
	Decode: func(b []byte, rv uint64) (*corev1.Namespace, error) {
		n := &corev1.Namespace{}
		if err := n.Unmarshal(b); err != nil {
			return nil, err
		}
		n.ResourceVersion = rvString(rv)
		return n, nil
	},
	Key: func(n *corev1.Namespace) string { return n.Name },
}

// ReplicaSets is the codec for apps/v1 ReplicaSets, which the apiserver
// stores under /registry/replicasets/<namespace>/<name>.
var ReplicaSets = sdk.Codec[appsv1.ReplicaSet]{
	Kind:   KindOpaque,
	Prefix: "/registry/replicasets/",
	Match: func(b []byte) bool {
		// The envelope begins with the type; no need to open it all.
		const head = 64
		if len(b) > head {
			b = b[:head]
		}
		return bytes.HasPrefix(b, magic) && bytes.Contains(b, []byte("apps/v1")) && bytes.Contains(b, []byte("\x0aReplicaSet"))
	},
	Decode: func(b []byte, rv uint64) (*appsv1.ReplicaSet, error) {
		_, _, raw, ok := OpenEnvelope(b)
		if !ok {
			return nil, errNotProto
		}
		rs := &appsv1.ReplicaSet{}
		if err := rs.Unmarshal(raw); err != nil {
			return nil, err
		}
		rs.ResourceVersion = rvString(rv)
		return rs, nil
	},
	Key: func(rs *appsv1.ReplicaSet) string { return key(&rs.ObjectMeta) },
}

type notProto struct{}

func (notProto) Error() string { return "stored bytes are not enveloped protobuf" }

var errNotProto = notProto{}

// PutPod stages a pod under its key. expected: sdk.Any, 0 to create, or
// the version it must be at. The stored form has no resourceVersion.
func PutPod(b *sdk.Batch, p *corev1.Pod, expected uint64) error {
	rv := p.ResourceVersion
	p.ResourceVersion = ""
	raw, err := p.Marshal()
	p.ResourceVersion = rv
	if err != nil {
		return err
	}
	b.Put(KindPod, p.Namespace, p.Name, raw, expected)
	return nil
}

func DeletePod(b *sdk.Batch, p *corev1.Pod, expected uint64) {
	b.Delete(KindPod, p.Namespace, p.Name, expected)
}

// PutEvent stages a core/v1 Event (always a create).
func PutEvent(b *sdk.Batch, e *corev1.Event) error {
	raw, err := e.Marshal()
	if err != nil {
		return err
	}
	b.Put(KindEvent, e.Namespace, e.Name, raw, 0)
	return nil
}

// PutReplicaSet stages a ReplicaSet at the version it was read at.
func PutReplicaSet(b *sdk.Batch, rs *appsv1.ReplicaSet, expected uint64) error {
	rv := rs.ResourceVersion
	rs.ResourceVersion = ""
	raw, err := rs.Marshal()
	rs.ResourceVersion = rv
	if err != nil {
		return err
	}
	env, err := Envelope("apps/v1", "ReplicaSet", raw)
	if err != nil {
		return err
	}
	b.Put(KindOpaque, "", "/registry/replicasets/"+rs.Namespace+"/"+rs.Name, env, expected)
	return nil
}
