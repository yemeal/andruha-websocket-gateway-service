use std::{
    collections::HashMap,
    env, fs,
    future::{Future, IntoFuture},
    io,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use axum::{Router, http::HeaderValue};
use jsonwebtoken::DecodingKey;
use tokio::{
    net::TcpListener,
    signal,
    time::{self, MissedTickBehavior, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{EnvFilter, filter::LevelFilter};

use crate::{
    ServiceError,
    application::{
        SubmitCommand, ports::CommandLimiter, presence::Presence, realtime::Realtime,
        typing::Typing,
    },
    core::{
        lifecycle::Lifecycle,
        settings::{self, KafkaSettings, PresenceSettings, Settings, WebsocketSettings},
    },
    entrypoints::{
        dispatcher, healthcheck, http,
        websocket::{self, Handshake},
    },
    infrastructure::{
        identity::JwtVerifier, kafka::KafkaPublisher, messages::Messages,
        profile_presence::ProfilePresence, valkey::Valkey,
    },
};

const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const PRESENCE_FLUSH_INTERVAL: Duration = Duration::from_secs(2);

async fn flush_presence(presence: Arc<Presence>, stopping: CancellationToken) {
    let mut tick = time::interval(PRESENCE_FLUSH_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut unavailable = false;
    loop {
        tokio::select! {
            _ = stopping.cancelled() => return,
            _ = tick.tick() => {
                let failed = presence.flush().await.is_err();
                if failed && !unavailable {
                    tracing::warn!("websocket_presence_flush_unavailable");
                } else if unavailable && !failed {
                    tracing::info!("websocket_presence_flush_recovered");
                }
                unavailable = failed;
            }
        }
    }
}

pub struct HandshakePolicy(Handshake);

impl HandshakePolicy {
    pub fn new(
        origins: impl IntoIterator<Item = HeaderValue>,
        keys: HashMap<String, DecodingKey>,
        issuer: &str,
    ) -> Result<Self, &'static str> {
        let verifier = Arc::new(JwtVerifier::new(keys, issuer)?);
        Ok(Self(Handshake::new(origins, verifier)?))
    }

    fn load(config: WebsocketSettings) -> Result<Self, ServiceError> {
        let origins = config
            .origins
            .split(',')
            .map(|origin| HeaderValue::from_str(origin.trim()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut keys = HashMap::new();
        for (kid, path) in config.key_paths {
            keys.insert(kid, DecodingKey::from_rsa_pem(&fs::read(path)?)?);
        }
        Ok(Self::new(origins, keys, &config.issuer)?)
    }
}

pub struct Application {
    router: Router,
    lifecycle: Arc<Lifecycle>,
}

impl Application {
    pub fn operational() -> Self {
        Self::build(None, None, None, Arc::new(Lifecycle::default()))
    }

    pub fn websocket(policy: HandshakePolicy) -> Self {
        Self::build(Some(policy), None, None, Arc::new(Lifecycle::default()))
    }

    pub async fn with_loopback_kafka(
        policy: HandshakePolicy,
        brokers: Vec<SocketAddr>,
    ) -> Result<Self, ServiceError> {
        let publisher = KafkaPublisher::on_loopback(brokers).await?;
        Self::configured(Some(policy), Some(publisher), None, None, None, true, false).await
    }

    pub async fn with_realtime(
        policy: HandshakePolicy,
        valkey_url: &str,
    ) -> Result<Self, ServiceError> {
        Self::configured(
            Some(policy),
            None,
            Some(valkey_url),
            None,
            None,
            false,
            false,
        )
        .await
    }

    async fn configured(
        policy: Option<HandshakePolicy>,
        publisher: Option<KafkaPublisher>,
        valkey_url: Option<&str>,
        messages_base_url: Option<&str>,
        presence_settings: Option<&PresenceSettings>,
        receipts_enabled: bool,
        attachments_enabled: bool,
    ) -> Result<Self, ServiceError> {
        let lifecycle = Arc::new(Lifecycle::default());
        let valkey = valkey_url.map(Valkey::new).transpose()?.map(|valkey| {
            Arc::new(if presence_settings.is_some() {
                valkey.with_presence()
            } else {
                valkey
            })
        });
        let realtime = if let Some(valkey) = &valkey {
            let mut realtime = Realtime::new(valkey.clone());
            if let Some(base_url) = messages_base_url {
                let messages = Arc::new(Messages::new(base_url)?);
                realtime =
                    realtime.with_journal(crate::application::sync::ReadJournal(messages.clone()));
                realtime = realtime.with_typing(Typing::new(messages.clone(), valkey.clone()));
                if let Some(settings) = presence_settings {
                    let profiles = Arc::new(ProfilePresence::new(
                        &settings.profile_base_url,
                        &settings.service_token,
                    )?);
                    let presence = Arc::new(Presence::new(messages, valkey.clone(), profiles));
                    let stopping = lifecycle.stopping.clone();
                    lifecycle
                        .sessions
                        .spawn(flush_presence(presence.clone(), stopping));
                    realtime = realtime.with_presence(presence);
                }
            }
            let realtime = Arc::new(realtime);
            valkey
                .clone()
                .start_subscriber(realtime.clone(), lifecycle.clone())
                .await;
            Some(realtime)
        } else {
            None
        };
        let commands = publisher.map(|publisher| {
            let publisher = Arc::new(publisher);
            publisher.clone().start_readiness_probe(lifecycle.clone());
            let limiter = valkey.map(|valkey| valkey as Arc<dyn CommandLimiter>);
            SubmitCommand::new(publisher, limiter, receipts_enabled)
                .with_attachments(attachments_enabled)
        });
        Ok(Self::build(policy, commands, realtime, lifecycle))
    }

    fn build(
        policy: Option<HandshakePolicy>,
        commands: Option<SubmitCommand>,
        realtime: Option<Arc<Realtime>>,
        lifecycle: Arc<Lifecycle>,
    ) -> Self {
        let websocket = policy.map_or_else(Router::new, |policy| {
            websocket::router(policy.0, commands, realtime, lifecycle.clone())
        });
        Self {
            router: http::router(lifecycle.clone(), websocket),
            lifecycle,
        }
    }

    pub fn router(&self) -> Router {
        self.router.clone()
    }

    pub fn start(&self) {
        self.lifecycle.start();
    }

    pub fn stop(&self) {
        self.lifecycle.stop();
    }

    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send,
    ) -> io::Result<()> {
        self.start();
        let stopping = self.lifecycle.stopping.clone();
        let server = axum::serve(listener, self.router())
            .with_graceful_shutdown(stopping.clone().cancelled_owned())
            .into_future();
        tokio::pin!(server);
        tokio::select! {
            result = &mut server => {
                self.stop();
                return result;
            }
            _ = shutdown => self.stop(),
        }
        match timeout(DRAIN_TIMEOUT, async {
            server.await?;
            self.lifecycle.sessions.wait().await;
            Ok(())
        })
        .await
        {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!("gateway_shutdown_deadline_exceeded");
                Ok(())
            }
        }
    }
}

impl Drop for Application {
    fn drop(&mut self) {
        self.stop();
    }
}

pub async fn run() -> Result<(), ServiceError> {
    match env::args_os().skip(1).collect::<Vec<_>>().as_slice() {
        [] => serve_from_env().await,
        [arg] if arg == "event-dispatcher" => serve_dispatcher().await,
        [arg] if arg == "healthcheck" => {
            let (host, port) = settings::listen_address()?;
            healthcheck::check(&host, port).await
        }
        _ => Err("usage: andruha-websocket-gateway [event-dispatcher|healthcheck]".into()),
    }
}

async fn serve_from_env() -> Result<(), ServiceError> {
    let settings = Settings::from_env()?;
    configure_logging(&settings)?;
    let policy = settings.websocket.map(HandshakePolicy::load).transpose()?;
    let publisher = match settings.kafka {
        None => None,
        Some(KafkaSettings::Loopback(servers)) => {
            let brokers = servers
                .iter()
                .map(|server| server.parse())
                .collect::<Result<_, _>>()?;
            Some(KafkaPublisher::on_loopback(brokers).await?)
        }
        Some(KafkaSettings::Scram {
            servers,
            username,
            password,
            mechanism,
            ca,
        }) => Some(
            KafkaPublisher::with_scram(servers, username, password, &mechanism, ca.as_deref())
                .await?,
        ),
    };
    let service = Application::configured(
        policy,
        publisher,
        settings.valkey_url.as_deref(),
        settings.messages_base_url.as_deref(),
        settings.presence.as_ref(),
        settings.receipts_enabled,
        settings.attachments_enabled,
    )
    .await?;
    let listener = TcpListener::bind((settings.host.as_str(), settings.port)).await?;
    tracing::info!(
        address = %listener.local_addr()?,
        service = %settings.service_name,
        version = %settings.version,
        environment = %settings.environment,
        "websocket_gateway_listening"
    );
    service.serve(listener, shutdown_signal()).await?;
    Ok(())
}

async fn serve_dispatcher() -> Result<(), ServiceError> {
    let settings = Settings::dispatcher()?;
    configure_logging(&settings)?;
    let valkey_url = settings
        .valkey_url
        .as_deref()
        .ok_or("event-dispatcher requires WS_VALKEY_URL")?;
    let kafka = settings
        .kafka
        .ok_or("event-dispatcher requires WS_KAFKA_BOOTSTRAP_SERVERS")?;
    let group = settings::dispatcher_group()?;
    let valkey = Arc::new(Valkey::new(valkey_url)?);
    let listener = TcpListener::bind((settings.host.as_str(), settings.port)).await?;
    let service = Application::operational();
    dispatcher::start(service.lifecycle.clone(), kafka, group, valkey)?;
    tracing::info!(
        address = %listener.local_addr()?,
        service = %settings.service_name,
        version = %settings.version,
        environment = %settings.environment,
        "websocket_event_dispatcher_listening"
    );
    service.serve(listener, shutdown_signal()).await?;
    Ok(())
}

fn configure_logging(settings: &Settings) -> Result<(), ServiceError> {
    let level = match settings.log_level.to_ascii_uppercase().as_str() {
        "WARNING" => LevelFilter::WARN,
        "CRITICAL" | "FATAL" => LevelFilter::ERROR,
        "NOTSET" => LevelFilter::TRACE,
        other => other.parse().map_err(|_| "invalid LOG_LEVEL")?,
    };
    let mut filter = EnvFilter::default().add_directive(level.into());
    for target in settings
        .mute_loggers
        .split(',')
        .map(str::trim)
        .filter(|target| !target.is_empty())
    {
        filter = filter.add_directive(format!("{target}=off").parse()?);
    }
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false);
    if settings.dev_logs {
        subscriber.try_init()?;
    } else {
        subscriber.json().try_init()?;
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut terminate) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            tokio::select! {
                _ = signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
            return;
        }
        tracing::warn!("gateway_sigterm_handler_unavailable");
    }
    let _ = signal::ctrl_c().await;
}
