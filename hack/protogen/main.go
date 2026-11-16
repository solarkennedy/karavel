// Command protogen writes the gateway's static JSON <-> protobuf tables
// (crates/karavel-gateway/src/k8s_static/tables.rs) from the Go types of
// k8s.io/api, and the golden fixtures that check them against Go's own
// marshalling (crates/karavel-gateway/src/k8s_static/fixtures/).
//
// The protobuf descriptors say what is on the wire; they do not say how
// the apiserver renders it as JSON, which follows the Go struct: whether a
// field is a pointer (present-but-zero is rendered, absent is not), its
// `omitempty`/`omitzero` options, inlined embeds. Those come from here.
//
//	go run . tables   > ../../crates/karavel-gateway/src/k8s_static/tables.rs
//	go run . fixtures ../../crates/karavel-gateway/src/k8s_static/fixtures
//
// fixtures also writes quantities.json: what Go's resource.Quantity makes
// of some 2,800 strings, for crates/karavel-gateway/src/k8s_static/quantity.rs.
//
// hack/protogen/gen.sh runs both.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"

	certv1 "k8s.io/api/certificates/v1"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	resourcev1 "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// The kinds the gateway's store keeps (store.rs KINDS), but Opaque.
var roots = []struct {
	apiVersion, kind string
	obj              any
}{
	{"v1", "Node", &corev1.Node{}},
	{"v1", "Pod", &corev1.Pod{}},
	{"coordination.k8s.io/v1", "Lease", &coordv1.Lease{}},
	{"v1", "Event", &corev1.Event{}},
	{"v1", "Namespace", &corev1.Namespace{}},
	{"v1", "Service", &corev1.Service{}},
	{"v1", "ConfigMap", &corev1.ConfigMap{}},
	{"v1", "Secret", &corev1.Secret{}},
	{"v1", "ServiceAccount", &corev1.ServiceAccount{}},
	{"node.k8s.io/v1", "RuntimeClass", &nodev1.RuntimeClass{}},
	{"storage.k8s.io/v1", "CSIDriver", &storagev1.CSIDriver{}},
	{"storage.k8s.io/v1", "CSINode", &storagev1.CSINode{}},
	{"certificates.k8s.io/v1", "PodCertificateRequest", &certv1.PodCertificateRequest{}},
	{"resource.k8s.io/v1", "ResourceSlice", &resourcev1.ResourceSlice{}},
}

// Types whose JSON (and for some, protobuf) is written by hand in Go.
var special = map[reflect.Type]string{
	reflect.TypeOf(metav1.Time{}):          "Time",
	reflect.TypeOf(metav1.MicroTime{}):     "MicroTime",
	reflect.TypeOf(resource.Quantity{}):    "Quantity",
	reflect.TypeOf(intstr.IntOrString{}):   "IntOrString",
	reflect.TypeOf(runtime.RawExtension{}): "Raw",
	reflect.TypeOf(metav1.FieldsV1{}):      "Raw",
}

type field struct {
	num    int
	json   string
	ty     string // Rust Ty
	card   string // Value | Ptr | Rep | Map
	omit   string // No | Empty | Zero
	inline bool
}

type msg struct {
	name    string // proto full name
	special string
	fields  []field
}

var (
	msgs  []*msg
	index = map[reflect.Type]int{}
)

func protoName(t reflect.Type) string {
	// k8s.io/api/core/v1 -> k8s.io.api.core.v1
	return strings.ReplaceAll(t.PkgPath(), "/", ".") + "." + t.Name()
}

func visit(t reflect.Type) int {
	if i, ok := index[t]; ok {
		return i
	}
	m := &msg{name: protoName(t), special: special[t]}
	if m.special == "" {
		m.special = "None"
	}
	i := len(msgs)
	index[t] = i
	msgs = append(msgs, m)
	if m.special != "None" {
		// Fields and JSON written by hand on the Rust side (k8s_static).
		return i
	}
	for fi := 0; fi < t.NumField(); fi++ {
		sf := t.Field(fi)
		pt := sf.Tag.Get("protobuf")
		jt, hasJSON := sf.Tag.Lookup("json")
		if pt == "" {
			if sf.Type == reflect.TypeOf(metav1.TypeMeta{}) || jt == "-" {
				continue
			}
			die("%s.%s: json %q but no protobuf tag", t, sf.Name, jt)
		}
		if !hasJSON || jt == "-" {
			die("%s.%s: protobuf without json", t, sf.Name)
		}
		parts := strings.Split(pt, ",")
		num, err := strconv.Atoi(parts[1])
		if err != nil {
			die("%s.%s: tag %q", t, sf.Name, pt)
		}
		jparts := strings.Split(jt, ",")
		f := field{num: num, json: jparts[0], omit: "No"}
		for _, o := range jparts[1:] {
			switch o {
			case "omitempty":
				if f.omit == "No" {
					f.omit = "Empty"
				}
			case "omitzero":
				f.omit = "Zero"
			case "inline":
				f.inline = true
			default:
				die("%s.%s: json option %q", t, sf.Name, o)
			}
		}
		if f.json == "" {
			if !sf.Anonymous && !f.inline {
				die("%s.%s: empty json name", t, sf.Name)
			}
			f.inline = true
		}
		ft := sf.Type
		switch {
		case ft.Kind() == reflect.Ptr:
			f.card = "Ptr"
			ft = ft.Elem()
		case ft.Kind() == reflect.Slice && ft.Elem().Kind() != reflect.Uint8:
			f.card = "Rep"
			ft = ft.Elem()
		case ft.Kind() == reflect.Map:
			if ft.Key().Kind() != reflect.String {
				die("%s.%s: map key %s", t, sf.Name, ft.Key())
			}
			f.card = "Map"
			ft = ft.Elem()
		default:
			f.card = "Value"
		}
		if f.inline && (f.card != "Value" || ft.Kind() != reflect.Struct) {
			die("%s.%s: inline %s", t, sf.Name, sf.Type)
		}
		f.ty = scalar(t, sf, ft, parts[0])
		m.fields = append(m.fields, f)
	}
	sort.Slice(m.fields, func(a, b int) bool { return m.fields[a].num < m.fields[b].num })
	return i
}

func scalar(t reflect.Type, sf reflect.StructField, ft reflect.Type, wire string) string {
	if ft.Kind() == reflect.Ptr || ft.Kind() == reflect.Slice && ft.Elem().Kind() != reflect.Uint8 || ft.Kind() == reflect.Map {
		die("%s.%s: nested container %s", t, sf.Name, sf.Type)
	}
	// The tag's wire type is not reliable (`SecretVolumeSource.defaultMode`
	// says bytes and is a varint in generated.pb.go): the Go kind decides.
	_ = wire
	want := func(string) {}
	switch ft.Kind() {
	case reflect.String:
		want("bytes")
		return "Ty::Str"
	case reflect.Bool:
		want("varint")
		return "Ty::Bool"
	case reflect.Int32:
		want("varint")
		return "Ty::I32"
	case reflect.Int64:
		want("varint")
		return "Ty::I64"
	case reflect.Float64:
		want("fixed64")
		return "Ty::F64"
	case reflect.Slice: // []byte
		want("bytes")
		return "Ty::Bytes"
	case reflect.Struct:
		want("bytes")
		return fmt.Sprintf("Ty::Msg(%d)", visit(ft))
	}
	die("%s.%s: unsupported %s", t, sf.Name, ft)
	return ""
}

func die(f string, a ...any) {
	fmt.Fprintf(os.Stderr, "protogen: "+f+"\n", a...)
	os.Exit(1)
}

func tables() {
	type root struct {
		av, kind string
		i        int
	}
	var rs []root
	for _, r := range roots {
		rs = append(rs, root{r.apiVersion, r.kind, visit(reflect.TypeOf(r.obj).Elem())})
	}
	w := os.Stdout
	fmt.Fprintf(w, "// @generated by hack/protogen (`hack/protogen/gen.sh`) from the Go types of\n")
	fmt.Fprintf(w, "// k8s.io/api %s. Do not edit.\n\n", version())
	fmt.Fprintf(w, "use super::{Card, Field, Msg, Omit, Special, Ty};\n\n")
	fmt.Fprintf(w, "/// The store's kinds: (apiVersion, kind, index into [`MSGS`]).\n")
	fmt.Fprintf(w, "pub static ROOTS: &[(&str, &str, u16)] = &[\n")
	for _, r := range rs {
		fmt.Fprintf(w, "    (%q, %q, %d),\n", r.av, r.kind, r.i)
	}
	fmt.Fprintf(w, "];\n\n")
	fmt.Fprintf(w, "pub static MSGS: &[Msg] = &[\n")
	for i, m := range msgs {
		max := 0
		for _, f := range m.fields {
			if f.num > max {
				max = f.num
			}
		}
		if max > 254 {
			die("%s: field number %d", m.name, max)
		}
		byNum := make([]string, max+1)
		for j := range byNum {
			byNum[j] = "255"
		}
		for j, f := range m.fields {
			byNum[f.num] = strconv.Itoa(j)
		}
		fmt.Fprintf(w, "    // %d\n    Msg {\n        name: %q,\n        special: Special::%s,\n", i, m.name, m.special)
		fmt.Fprintf(w, "        by_num: &[%s],\n        fields: &[\n", strings.Join(byNum, ", "))
		for _, f := range m.fields {
			fmt.Fprintf(w, "            Field { num: %d, json: %q, ty: %s, card: Card::%s, omit: Omit::%s, inline: %v },\n",
				f.num, f.json, f.ty, f.card, f.omit, f.inline)
		}
		fmt.Fprintf(w, "        ],\n    },\n")
	}
	fmt.Fprintf(w, "];\n")
}

func version() string {
	for _, p := range []string{"../../crates/karavel-k8s-proto/proto/VERSION"} {
		if b, err := os.ReadFile(p); err == nil {
			return strings.TrimSpace(string(b))
		}
	}
	return "v0.37.1"
}

// fixtures reads every <name>.json under dir/in, decodes it into the Go
// type as the apiserver would, and writes dir/<name>.golden.json: the
// protobuf Go marshals (base64) and the JSON Go renders from that
// protobuf, with resourceVersion cleared (the store keeps it outside the
// bytes).
func fixtures(dir string) {
	ins, err := filepath.Glob(filepath.Join(dir, "in", "*.json"))
	if err != nil || len(ins) == 0 {
		die("no fixtures under %s/in", dir)
	}
	for _, in := range ins {
		raw, err := os.ReadFile(in)
		if err != nil {
			die("%v", err)
		}
		// Compact: a RawExtension or FieldsV1 keeps the bytes it was
		// given, and the store re-serializes the JSON it holds.
		var cb bytes.Buffer
		if err := json.Compact(&cb, raw); err != nil {
			die("%s: %v", in, err)
		}
		b := cb.Bytes()
		var tm metav1.TypeMeta
		if err := json.Unmarshal(b, &tm); err != nil {
			die("%s: %v", in, err)
		}
		var obj any
		for _, r := range roots {
			if r.apiVersion == tm.APIVersion && r.kind == tm.Kind {
				obj = reflect.New(reflect.TypeOf(r.obj).Elem()).Interface()
			}
		}
		if obj == nil {
			die("%s: no root %s %s", in, tm.APIVersion, tm.Kind)
		}
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(obj); err != nil {
			die("%s: %v", in, err)
		}
		obj.(metav1.Object).SetResourceVersion("")
		pb, err := obj.(interface{ Marshal() ([]byte, error) }).Marshal()
		if err != nil {
			die("%s: marshal: %v", in, err)
		}
		back := reflect.New(reflect.TypeOf(obj).Elem()).Interface()
		if err := back.(interface{ Unmarshal([]byte) error }).Unmarshal(pb); err != nil {
			die("%s: unmarshal: %v", in, err)
		}
		reflect.ValueOf(back).Elem().FieldByName("TypeMeta").Set(reflect.ValueOf(tm))
		js, err := json.Marshal(back)
		if err != nil {
			die("%s: %v", in, err)
		}
		out, _ := json.MarshalIndent(map[string]any{
			"apiVersion": tm.APIVersion,
			"kind":       tm.Kind,
			"proto":      base64.StdEncoding.EncodeToString(pb),
			"json":       json.RawMessage(js),
		}, "", "  ")
		name := strings.TrimSuffix(filepath.Base(in), ".json")
		if err := os.WriteFile(filepath.Join(dir, name+".golden.json"), append(out, '\n'), 0o644); err != nil {
			die("%v", err)
		}
	}
}

// quantityCases are the quantities written to fixtures/quantities.json
// with what Go makes of each: the forms a manifest carries, the edges of
// the parser's two paths (an int64 and a big decimal), and what it refuses.
var quantityCases = []string{
	"0", "1", "100m", "0.1", "0.5", "1.5", "1000", "1000m", "1500m", "1024", "32", "256Gi",
	"64Mi", "0.5Gi", "1.5Gi", "1024Ki", "1024Mi", "1000Ki", "8Ki", "0.5Ki", "1Ei", "8Ei", "9Ei",
	"1023Ki", "0.001Ki", "1e3", "1E3", "1e-3", "1e0", "12e6", "1.5e3", "5e-10", "1E", "1000E",
	"1000000E", "1k", "1M", "1G", "1T", "1P", "10k", "100k", "1000k", "0.1k", "1n", "1u",
	"0.1n", "0.0000000001", "0.9n", "1.0000000001", "+1", "+0.5", "-1", "-0.5", "-0", "+0",
	"-1.5Gi", "-1024Ki", "-0.1n", "00", "01", "007", "0k", "0Ki", "0.0", "0.000", "1.", "1.k",
	"1.Ki", ".5", ".", ".Ki", "-", "+", " 1 ", "1 ", "100", "1000000", "1234567",
	"123456789012345678", "1234567890123456789", "12345678901234567890",
	"123456789012345678901234567890", "9223372036854775807", "9223372036854775808",
	"0.123456789012345678", "0.1234567891", "1.000000000000000000001", "100000000000000000000m",
	"999999999999999999999Ki", "8191Pi", "8192Pi", "7Ei", "0.5Ei", "1.5Ei", "0.3Mi", "2.5Mi",
	"1100m", "250m", "0.25", "2.50", "3.000", "1.0", "10.0", "100.5", "1e", "e3", "1ki", "1K",
	"1Kib", "1mi", "1 Gi", "abc", "", "1e+3", "1e-0", "1e03", "1e1", "1e2", "1e18", "1e19",
	"1e-9", "1e-10", "1.5e-9", "10e-10", "1m", "10m", "1000u", "1000000n", "1500u", "0.5m",
	"0.0005", "1E3i", "1ee3", "1e3e", "--1", "1..2", "1.2.3", "0x10", "1_000", "１", "NaN", "inf",
}

// quantities writes what Go's Quantity makes of each case, hand-picked
// and generated: [input, output], or [input, null] where Go refuses it.
// The output is the string a decoded Quantity marshals, to protobuf and
// to JSON alike.
func quantities(path string) {
	cases := append([]string{}, quantityCases...)
	// A fixed generator, so the file only changes when Go's answer does.
	seed := uint64(0x9e3779b97f4a7c15)
	rnd := func(n int) int {
		seed ^= seed << 13
		seed ^= seed >> 7
		seed ^= seed << 17
		return int(seed % uint64(n))
	}
	suffixes := []string{"", "", "", "m", "m", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei", "n", "u", "k", "M", "G", "T", "P", "E"}
	digits := func(max int) string {
		n := rnd(max)
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('0' + rnd(10))
			if rnd(3) == 0 {
				b[i] = '0'
			}
		}
		return string(b)
	}
	for i := 0; i < 3000; i++ {
		s := []string{"", "", "", "", "-", "+"}[rnd(6)]
		max := []int{4, 4, 8, 22}[rnd(4)]
		s += digits(max)
		if rnd(2) == 0 {
			s += "." + digits([]int{3, 4, 12, 24}[rnd(4)])
		}
		if rnd(8) == 0 {
			s += []string{"e", "E"}[rnd(2)] + []string{"", "", "-", "+"}[rnd(4)] + strconv.Itoa(rnd(24))
		} else {
			s += suffixes[rnd(len(suffixes))]
		}
		cases = append(cases, s)
	}
	seen := map[string]bool{}
	var buf bytes.Buffer
	buf.WriteString("[\n")
	first := true
	for _, c := range cases {
		if seen[c] {
			continue
		}
		seen[c] = true
		in, _ := json.Marshal(c)
		var q resource.Quantity
		out := []byte("null")
		if err := json.Unmarshal(in, &q); err == nil {
			pb, err := q.Marshal()
			if err != nil {
				die("%q: %v", c, err)
			}
			var back resource.Quantity
			if err := back.Unmarshal(pb); err != nil {
				die("%q: %v", c, err)
			}
			js, _ := json.Marshal(q)
			js2, _ := json.Marshal(back)
			out, _ = json.Marshal(q.String())
			if !bytes.Equal(js, out) || !bytes.Equal(js2, out) {
				die("%q: JSON %s, protobuf %s, back %s", c, js, out, js2)
			}
		}
		if !first {
			buf.WriteString(",\n")
		}
		first = false
		fmt.Fprintf(&buf, "[%s, %s]", in, out)
	}
	buf.WriteString("\n]\n")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		die("%v", err)
	}
}

func main() {
	if len(os.Args) < 2 {
		die("usage: protogen tables | fixtures <dir>")
	}
	switch os.Args[1] {
	case "tables":
		tables()
	case "fixtures":
		if len(os.Args) != 3 {
			die("usage: protogen fixtures <dir>")
		}
		fixtures(os.Args[2])
		quantities(filepath.Join(os.Args[2], "quantities.json"))
	default:
		die("unknown command %q", os.Args[1])
	}
}
