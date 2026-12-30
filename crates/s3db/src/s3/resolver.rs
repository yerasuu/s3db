//! Looks up the host of the endpoint without depending on the pool of the runtime.
//!
//! The resolver that the SDK's own client has asks the system on tokio's threads for what blocks and there alone.
//! With all of them taken no lookup begins, so no new connection is made before its time is over.

use crate::blocking;
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use aws_smithy_http_client::{Builder, ConnectorBuilder};
use aws_smithy_runtime_api::client::dns::{DnsFuture, ResolveDns, ResolveDnsError};
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use futures::future::{BoxFuture, FutureExt, Shared, WeakShared};
use std::io;
use std::net::{IpAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex, PoisonError};

/// The SDK's default client but for the resolver: the same TLS, and the proxies that the environment names.
///
/// `build_with_resolver` of [`Builder`] would be shorter, and leaves the proxies out.
pub(super) fn http_client() -> SharedHttpClient {
    let resolver = Resolver::default();
    Builder::new().build_with_connector_fn(move |settings, components| {
        let mut connector = ConnectorBuilder::default().tls_provider(Provider::Rustls(CryptoMode::AwsLc));
        connector.set_connector_settings(settings.cloned());
        if let Some(components) = components {
            connector.set_sleep_impl(components.sleep_impl());
        }
        connector.set_proxy_config(Some(ProxyConfig::from_env()));
        connector.build_with_resolver(resolver.clone())
    })
}

/// Its error is shared by all who wait for it.
type Lookup = BoxFuture<'static, Result<Vec<IpAddr>, Arc<io::Error>>>;

/// Connections opened at once share a lookup. One for each could take up all the rescue threads of [`blocking`]
/// while the name server doesn't answer, and hold up what has to get to the disk meanwhile.
#[derive(Clone, Debug, Default)]
struct Resolver(Arc<Mutex<Option<UnderWay>>>);

#[derive(Debug)]
struct UnderWay {
    host: String,
    /// Weak, so that one that everybody gave up on isn't there to answer much later with what was true then.
    lookup: WeakShared<Lookup>,
}

impl Resolver {
    /// A backend has one host, or that of its proxy, so the last one is all there is to remember.
    fn lookup(&self, host: &str) -> Shared<Lookup> {
        let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let under_way = last.as_ref().filter(|last| last.host == host);
        if let Some(lookup) = under_way.and_then(|last| last.lookup.upgrade()) {
            return lookup;
        }
        let name = host.to_string();
        let lookup = blocking::run_io(move || {
            let addresses = (name.as_str(), 0).to_socket_addrs()?;
            Ok(addresses.map(|address| address.ip()).collect())
        });
        let lookup = lookup.map(|found| found.map_err(Arc::new)).boxed().shared();
        *last = lookup.downgrade().map(|lookup| UnderWay {
            host: host.to_string(),
            lookup,
        });
        lookup
    }
}

impl ResolveDns for Resolver {
    fn resolve_dns<'a>(&'a self, name: &'a str) -> DnsFuture<'a> {
        let lookup = self.lookup(name);
        DnsFuture::new(async move { lookup.await.map_err(ResolveDnsError::new) })
    }
}
