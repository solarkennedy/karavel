//! Round-trip a Pod through the generated types to prove the vendored protos
//! and prost codegen agree.

#[cfg(test)]
mod tests {
    use crate::k8s::io::api::core::v1 as corev1;
    use crate::k8s::io::apimachinery::pkg::apis::meta::v1 as metav1;
    use prost::Message;

    #[test]
    fn pod_round_trips() {
        let pod = corev1::Pod {
            metadata: Some(metav1::ObjectMeta {
                name: Some("res-0".into()),
                namespace: Some("default".into()),
                ..Default::default()
            }),
            spec: Some(corev1::PodSpec {
                node_name: Some("kwok-node-0".into()),
                ..Default::default()
            }),
            status: None,
        };
        let bytes = pod.encode_to_vec();
        let back = corev1::Pod::decode(bytes.as_slice()).unwrap();
        assert_eq!(back, pod);
        assert_eq!(back.spec.unwrap().node_name.as_deref(), Some("kwok-node-0"));
    }
}
