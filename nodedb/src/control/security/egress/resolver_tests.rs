use super::*;
use std::collections::HashMap;

/// A fixed host table in place of DNS.
pub(crate) struct TableLookup(pub HashMap<String, Vec<IpAddr>>);

impl HostLookup for TableLookup {
    fn lookup(&self, host: &str) -> LookupFuture {
        let answer = self.0.get(host).cloned();
        Box::pin(async move {
            answer.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "no such host"))
        })
    }
}

pub(crate) fn table(entries: &[(&str, &str)]) -> Arc<dyn HostLookup> {
    let mut map: HashMap<String, Vec<IpAddr>> = HashMap::new();
    for (host, ip) in entries {
        let ip: IpAddr = ip.parse().expect("ip");
        map.entry((*host).to_string()).or_default().push(ip);
    }
    Arc::new(TableLookup(map))
}

#[tokio::test]
async fn a_name_rebound_to_a_private_address_is_refused_at_resolve() {
    let lookup = table(&[
        ("cdn.example.com", "93.184.216.34"),
        ("rebind.example.com", "169.254.169.254"),
    ]);
    let resolver = EgressResolver::new(Arc::new(EgressPolicy::strict()), lookup);
    let name: Name = "cdn.example.com".parse().expect("name");
    let addrs: Vec<SocketAddr> = resolver.resolve(name).await.expect("public").collect();
    assert_eq!(addrs.len(), 1);
    let name: Name = "rebind.example.com".parse().expect("name");
    assert!(resolver.resolve(name).await.is_err());
}
