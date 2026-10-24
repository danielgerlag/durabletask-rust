use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

use crate::{Error, Result, proto::task_hub_sidecar_service_client::TaskHubSidecarServiceClient};

#[derive(Clone)]
pub struct Connection {
    endpoint: String,
    task_hub: String,
    authentication: Authentication,
}

#[derive(Clone)]
enum Authentication {
    None,
    #[cfg(feature = "azure")]
    Azure {
        credential: std::sync::Arc<dyn azure_core::credentials::TokenCredential>,
        scope: String,
        cached: std::sync::Arc<tokio::sync::Mutex<Option<azure_core::credentials::AccessToken>>>,
    },
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("endpoint", &self.endpoint)
            .field("task_hub", &self.task_hub)
            .field(
                "authenticated",
                &!matches!(self.authentication, Authentication::None),
            )
            .finish()
    }
}

impl Connection {
    pub fn emulator(endpoint: impl Into<String>, task_hub: impl Into<String>) -> Result<Self> {
        Self::new(
            endpoint.into(),
            task_hub.into(),
            Authentication::None,
            "http",
        )
    }

    #[cfg(feature = "azure")]
    pub fn azure(
        endpoint: impl Into<String>,
        task_hub: impl Into<String>,
        credential: std::sync::Arc<dyn azure_core::credentials::TokenCredential>,
    ) -> Result<Self> {
        Self::new(
            endpoint.into(),
            task_hub.into(),
            Authentication::Azure {
                credential,
                scope: "https://durabletask.io/.default".into(),
                cached: Default::default(),
            },
            "https",
        )
    }

    /// Change the resource URI used to request access tokens for a different cloud or deployment.
    /// Configure the identity provider's authority URL separately through Azure Identity.
    #[cfg(feature = "azure")]
    pub fn with_token_audience(mut self, audience: &str) -> Result<Self> {
        let resource = audience.trim().trim_end_matches('/');
        let resource = resource
            .strip_suffix("/.default")
            .unwrap_or(resource)
            .trim_end_matches('/');
        if resource.is_empty() || resource.chars().any(char::is_whitespace) {
            return Err(Error::InvalidArgument(
                "token audience must be a nonempty URI".into(),
            ));
        }
        let uri: tonic::codegen::http::Uri = resource
            .parse()
            .map_err(|_| Error::InvalidArgument("invalid token audience URI".into()))?;
        if uri.scheme().is_none() {
            return Err(Error::InvalidArgument(
                "token audience must have a URI scheme".into(),
            ));
        }
        match &mut self.authentication {
            Authentication::Azure { scope, cached, .. } => {
                *scope = format!("{resource}/.default");
                *cached = Default::default();
            }
            Authentication::None => {
                return Err(Error::InvalidArgument(
                    "an emulator connection has no token audience".into(),
                ));
            }
        }
        Ok(self)
    }

    fn new(
        endpoint: String,
        task_hub: String,
        authentication: Authentication,
        scheme: &str,
    ) -> Result<Self> {
        crate::types::validate_name(&task_hub)?;
        if !task_hub.is_ascii() {
            return Err(Error::InvalidArgument(
                "task hub must be ASCII gRPC metadata".into(),
            ));
        }
        task_hub
            .parse::<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>()
            .map_err(|_| Error::InvalidArgument("task hub is not valid gRPC metadata".into()))?;
        let uri: tonic::codegen::http::Uri = endpoint
            .parse()
            .map_err(|_| Error::InvalidArgument("invalid scheduler endpoint".into()))?;
        if uri.scheme_str() != Some(scheme)
            || uri.authority().is_none()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.path_and_query().is_some_and(|p| p.as_str() != "/")
        {
            return Err(Error::InvalidArgument(format!(
                "scheduler endpoint must be a {scheme}:// host without credentials, path, or query"
            )));
        }
        Endpoint::from_shared(endpoint.clone())?;
        Ok(Self {
            endpoint,
            task_hub,
            authentication,
        })
    }

    pub async fn check(&self) -> Result<()> {
        let transport = self.open(None).await?;
        let mut request = transport.request(()).await?;
        request.set_timeout(std::time::Duration::from_secs(15));
        transport.client.clone().hello(request).await?;
        Ok(())
    }

    pub(crate) async fn open(&self, worker_id: Option<String>) -> Result<Transport> {
        let mut endpoint = Endpoint::from_shared(self.endpoint.clone())?
            .connect_timeout(std::time::Duration::from_secs(15))
            .http2_keep_alive_interval(std::time::Duration::from_secs(120))
            .keep_alive_timeout(std::time::Duration::from_secs(20))
            .keep_alive_while_idle(true);
        if self.endpoint.starts_with("https://") {
            endpoint = endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?;
        }
        let channel = endpoint.connect().await?;
        Ok(Transport {
            client: TaskHubSidecarServiceClient::new(channel)
                .max_decoding_message_size(64 * 1024 * 1024)
                .max_encoding_message_size(4 * 1024 * 1024),
            connection: self.clone(),
            worker_id,
        })
    }
}

#[derive(Clone)]
pub(crate) struct Transport {
    pub(crate) client: TaskHubSidecarServiceClient<Channel>,
    connection: Connection,
    worker_id: Option<String>,
}

impl Transport {
    pub(crate) async fn request<T>(&self, message: T) -> Result<Request<T>> {
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "taskhub",
            self.connection.task_hub.parse().map_err(|_| {
                Error::InvalidArgument("task hub is not valid gRPC metadata".into())
            })?,
        );
        request.metadata_mut().insert(
            "x-user-agent",
            concat!("durabletask-rust/", env!("CARGO_PKG_VERSION"))
                .parse()
                .expect("package version is valid metadata"),
        );
        if let Some(worker_id) = &self.worker_id {
            request.metadata_mut().insert(
                "workerid",
                worker_id.parse().map_err(|_| {
                    Error::InvalidArgument("worker ID is not valid metadata".into())
                })?,
            );
        }
        #[cfg(feature = "azure")]
        if let Authentication::Azure {
            credential,
            scope,
            cached,
        } = &self.connection.authentication
        {
            use azure_core::time::{Duration, OffsetDateTime};
            let mut cached = cached.lock().await;
            let refresh_at = OffsetDateTime::now_utc() + Duration::minutes(5);
            if cached
                .as_ref()
                .is_none_or(|token| token.expires_on <= refresh_at)
            {
                let token = credential
                    .get_token(&[scope.as_str()], None)
                    .await
                    .map_err(|error| Error::Authentication(error.to_string()))?;
                if token.expires_on <= OffsetDateTime::now_utc() {
                    return Err(Error::Authentication(
                        "credential returned an expired access token".into(),
                    ));
                }
                *cached = Some(token);
            }
            let token = cached.as_ref().expect("validated token cache");
            let mut authorization = format!("Bearer {}", token.token.secret())
                .parse::<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>()
                .map_err(|_| {
                    Error::Authentication(
                        "credential returned invalid authorization metadata".into(),
                    )
                })?;
            authorization.set_sensitive(true);
            request
                .metadata_mut()
                .insert("authorization", authorization);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emulator_configuration_is_explicit_and_validated() {
        assert!(Connection::emulator("http://127.0.0.1:8080", "test").is_ok());
        for endpoint in [
            "https://example.com",
            "http://user:password@localhost",
            "http://localhost/path",
            "http://localhost?query",
        ] {
            assert!(Connection::emulator(endpoint, "test").is_err());
        }
        assert!(Connection::emulator("http://127.0.0.1:8080", "").is_err());
        assert!(Connection::emulator("http://127.0.0.1:8080", "non-ascii-\u{100}").is_err());
    }

    #[cfg(feature = "azure")]
    mod azure {
        use super::*;
        use azure_core::{
            credentials::{AccessToken, TokenCredential, TokenRequestOptions},
            time::{Duration, OffsetDateTime},
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        };

        #[derive(Debug)]
        struct Credential {
            calls: AtomicUsize,
            scopes: Mutex<Vec<String>>,
            lifetime: Duration,
        }

        #[async_trait::async_trait]
        impl TokenCredential for Credential {
            async fn get_token(
                &self,
                scopes: &[&str],
                _: Option<TokenRequestOptions<'_>>,
            ) -> azure_core::Result<AccessToken> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.scopes
                    .lock()
                    .unwrap()
                    .extend(scopes.iter().map(ToString::to_string));
                Ok(AccessToken::new(
                    "local-test-token",
                    OffsetDateTime::now_utc() + self.lifetime,
                ))
            }
        }

        fn transport(lifetime: Duration) -> (Transport, Arc<Credential>) {
            let credential = Arc::new(Credential {
                calls: AtomicUsize::new(0),
                scopes: Mutex::new(vec![]),
                lifetime,
            });
            let connection =
                Connection::azure("https://example.com", "hub", credential.clone()).unwrap();
            let client = TaskHubSidecarServiceClient::new(
                Endpoint::from_static("https://example.com").connect_lazy(),
            );
            (
                Transport {
                    client,
                    connection,
                    worker_id: Some("worker".into()),
                },
                credential,
            )
        }

        #[tokio::test]
        async fn credentials_are_cached_and_metadata_is_attached() {
            let (transport, credential) = transport(Duration::hours(1));
            let first = transport.request(()).await.unwrap();
            transport.request(()).await.unwrap();
            assert_eq!(credential.calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                *credential.scopes.lock().unwrap(),
                vec!["https://durabletask.io/.default"]
            );
            assert_eq!(first.metadata().get("taskhub").unwrap(), "hub");
            assert_eq!(first.metadata().get("workerid").unwrap(), "worker");
            assert!(
                first
                    .metadata()
                    .get("authorization")
                    .unwrap()
                    .is_sensitive()
            );
        }

        #[tokio::test]
        async fn expiring_tokens_refresh_and_expired_tokens_fail() {
            let (transport, credential) = transport(Duration::minutes(1));
            transport.request(()).await.unwrap();
            transport.request(()).await.unwrap();
            assert_eq!(credential.calls.load(Ordering::SeqCst), 2);
            let (expired, _) = self::transport(Duration::seconds(-1));
            assert!(matches!(
                expired.request(()).await,
                Err(Error::Authentication(_))
            ));
        }

        #[tokio::test]
        async fn audience_is_separate_from_endpoint_and_requires_tls() {
            let (mut transport, credential) = transport(Duration::hours(1));
            transport.connection = transport
                .connection
                .with_token_audience("https://durabletask.azure.us/.default/")
                .unwrap();
            transport.request(()).await.unwrap();
            assert_eq!(
                *credential.scopes.lock().unwrap(),
                vec!["https://durabletask.azure.us/.default"]
            );
            assert!(Connection::azure("http://example.com", "hub", credential).is_err());
            assert!(transport.connection.with_token_audience(" ").is_err());
        }
    }
}
