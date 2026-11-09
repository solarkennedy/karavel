//! Generate the etcd v3 gRPC server types (`proto/etcd`, vendored by
//! `hack/vendor-etcd-protos.sh`) for the north door's storage seam.
fn main() {
    let dir = std::path::Path::new("proto/etcd");
    println!("cargo:rerun-if-changed=proto/etcd");
    tonic_build::configure()
        .build_client(false)
        .build_server(true)
        .compile_protos(
            &[
                dir.join("rpc.proto"),
                dir.join("kv.proto"),
                dir.join("auth.proto"),
            ],
            &[dir],
        )
        .expect("compile etcd protos");
}
