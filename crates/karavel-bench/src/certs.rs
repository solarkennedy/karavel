//! Mint a dev CA, a serving certificate and client certificates with
//! kubeconfigs into a directory: what a stock control plane
//! (`hack/stock/control-plane.sh`) and the kwok fleet
//! (`hack/cloud/kwok-fleet.sh`) need, in the same layout the gateway
//! harnesses write. Kubeconfig paths are relative so the directory can
//! be shipped as it is.

use karavel_gateway::DevCa;
use std::path::PathBuf;

#[derive(clap::Args, Debug)]
pub struct CertsArgs {
    #[arg(long, default_value = "target/certs")]
    pub dir: PathBuf,
    /// Address in the serving certificate and the kubeconfigs' server URL.
    #[arg(long, default_value = "127.0.0.1:6443")]
    pub advertise: String,
    /// Client identities as `name[@org]` (names contain colons), one
    /// kubeconfig each, written as kubeconfig-<name with : as _>. Default
    /// org: system:nodes. kwok fleet identities are `kwok-<g>` with
    /// kubeconfig-<g>, so pass `--kwok-procs`.
    #[arg(long, value_delimiter = ',')]
    pub client: Vec<String>,
    /// Also mint kwok-0..N-1 (org system:nodes) as kubeconfig-<g>.
    #[arg(long, default_value_t = 0)]
    pub kwok_procs: usize,
    /// Also mint a certificate for each of these replicas of a
    /// replicated store, for TLS between them (`gateway --raft-tls-*`):
    /// replica-<i>.pem and replica-<i>-key.pem, signed by the same CA.
    #[arg(long, value_delimiter = ',')]
    pub replica: Vec<u64>,
}

pub fn run(a: CertsArgs) {
    std::fs::create_dir_all(&a.dir).expect("dir");
    let ca = DevCa::load_or_create(&a.dir);
    let addr: std::net::SocketAddr = a.advertise.parse().expect("advertise addr");
    let (cert, key) = ca.server(addr);
    std::fs::write(a.dir.join("server.pem"), cert).unwrap();
    std::fs::write(a.dir.join("server-key.pem"), key).unwrap();
    let mut idents: Vec<(String, String, String)> = Vec::new(); // (cn, org, file stem)
    for c in &a.client {
        let (cn, org) = match c.split_once('@') {
            Some((cn, org)) => (cn.to_string(), org.to_string()),
            None => (c.to_string(), "system:nodes".to_string()),
        };
        let stem = cn.replace(':', "_");
        idents.push((cn, org, stem));
    }
    for g in 0..a.kwok_procs {
        idents.push((format!("kwok-{g}"), "system:nodes".into(), g.to_string()));
    }
    for (cn, org, stem) in &idents {
        let (c, k) = ca.client(cn, org);
        std::fs::write(a.dir.join(format!("client-{stem}.pem")), c).unwrap();
        std::fs::write(a.dir.join(format!("client-{stem}-key.pem")), k).unwrap();
        std::fs::write(
            a.dir.join(format!("kubeconfig-{stem}")),
            format!(
                "apiVersion: v1\nkind: Config\ncurrent-context: karavel\nclusters:\n- name: karavel\n  cluster:\n    server: https://{}\n    certificate-authority: ca.pem\ncontexts:\n- name: karavel\n  context:\n    cluster: karavel\n    user: {cn}\nusers:\n- name: {cn}\n  user:\n    client-certificate: client-{stem}.pem\n    client-key: client-{stem}-key.pem\n",
                a.advertise
            ),
        )
        .unwrap();
    }
    for id in &a.replica {
        let (c, k) = ca.replica(*id);
        std::fs::write(a.dir.join(format!("replica-{id}.pem")), c).unwrap();
        std::fs::write(a.dir.join(format!("replica-{id}-key.pem")), k).unwrap();
    }
    println!(
        "{}: ca.pem, server.pem, {} client(s), {} replica(s)",
        a.dir.display(),
        idents.len(),
        a.replica.len()
    );
}
