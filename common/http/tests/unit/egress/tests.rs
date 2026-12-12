use super::*;

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn resolve(policy: &EgressPolicy, name: &str) -> Result<Vec<SocketAddr>, EgressRefused> {
    let name: reqwest::dns::Name = name.parse().unwrap();
    let outcome = block_on(policy.resolver().resolve(name));
    match outcome {
        Ok(addrs) => Ok(addrs.collect()),
        Err(error) => Err(*error
            .downcast::<EgressRefused>()
            .expect("an egress refusal")),
    }
}

#[test]
fn resolver_refuses_a_name_whose_system_answer_is_loopback() {
    // `localhost` resolves to loopback on every supported system: no network is needed.
    let strict = EgressPolicy::strict(Vec::<String>::new());
    assert_eq!(
        resolve(&strict, "localhost"),
        Err(EgressRefused(RefusalReason::Loopback))
    );
}

#[test]
fn resolver_passes_the_system_answer_for_an_allowed_name() {
    let allowed = EgressPolicy::strict(["localhost".to_owned()]);
    let addrs = resolve(&allowed, "localhost").unwrap();
    assert!(!addrs.is_empty());
}
