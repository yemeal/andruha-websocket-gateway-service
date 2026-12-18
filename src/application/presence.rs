use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use tokio::sync::{Notify, watch};
use uuid::Uuid;

use super::{
    ports::{LastSeenStore, PresenceAudience, PresenceRegistry, PresenceUnavailable},
    realtime::Route,
};

pub(crate) const MAX_VISIBLE_MEMBERS: usize = 50;
const MAX_LIST_SCAN_PAGES: usize = 4;
const MAX_CACHED_DIRECTS: usize = 2_000;
const CATALOG_SCAN_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) enum Audience {
    Direct(Uuid),
    Group(Vec<Uuid>),
}

#[derive(Clone, Copy)]
pub(crate) struct Activity {
    pub user_id: Uuid,
    pub online: bool,
    pub last_seen_at: Option<i64>,
    pub expires_in_ms: Option<u64>,
}

#[derive(Clone, Copy)]
pub(crate) struct Change {
    pub activity: Activity,
    pub revision: u64,
}

pub(crate) struct LiveSnapshot {
    pub revision: u64,
    pub activities: Vec<Activity>,
}

#[derive(Default)]
pub(crate) struct View<'a> {
    pub activities: Vec<Activity>,
    pub observation: Option<Observation<'a>>,
}

enum Subscriber {
    Detail(watch::Sender<Option<Change>>),
    List(Arc<ListUpdates>),
}

type Watchers = HashMap<Uuid, HashMap<Uuid, Subscriber>>;

#[derive(Default)]
struct ListUpdates {
    pending: Mutex<HashMap<Uuid, Change>>,
    ready: Notify,
}

pub(crate) struct DirectPage {
    pub peers: HashMap<Uuid, Uuid>,
    pub next: Option<String>,
}

#[derive(Default)]
pub(crate) struct DirectCatalog {
    peers: HashMap<Uuid, Uuid>,
    cursor: Option<String>,
    complete: bool,
    last_scan: Option<Instant>,
}

pub(crate) struct ListObservation<'a> {
    presence: &'a Presence,
    route: Route,
    subjects: Vec<Uuid>,
    revision: u64,
    updates: Arc<ListUpdates>,
}

pub(crate) struct Presence {
    audience: Arc<dyn PresenceAudience>,
    registry: Arc<dyn PresenceRegistry>,
    saved: Arc<dyn LastSeenStore>,
    watchers: Mutex<Watchers>,
}

pub(crate) struct Observation<'a> {
    presence: &'a Presence,
    subject: Uuid,
    route: Route,
    revision: u64,
    updates: watch::Receiver<Option<Change>>,
}

pub(crate) struct OpenPresence<'a> {
    pub dialog_id: Uuid,
    pub members: Option<&'a [Uuid]>,
    pub direct_peer: Option<Uuid>,
    pub route: Route,
    pub lifetime: Duration,
    pub access_token: &'a str,
}

impl Presence {
    pub fn new(
        audience: Arc<dyn PresenceAudience>,
        registry: Arc<dyn PresenceRegistry>,
        saved: Arc<dyn LastSeenStore>,
    ) -> Self {
        Self {
            audience,
            registry,
            saved,
            watchers: Mutex::default(),
        }
    }

    pub async fn open(&self, input: OpenPresence<'_>) -> Result<View<'_>, PresenceUnavailable> {
        let audience = if let Some(peer) = input.direct_peer {
            Some(Audience::Direct(peer))
        } else {
            self.audience
                .audience(input.dialog_id, input.route.user, input.access_token)
                .await?
        };
        match (audience, input.members) {
            (Some(Audience::Direct(peer)), None) => {
                self.observe(peer, input.route, input.lifetime).await
            }
            (Some(Audience::Group(participants)), Some(members)) => {
                let allowed: HashSet<_> = participants.into_iter().collect();
                let mut unique = HashSet::new();
                let users: Vec<_> = members
                    .iter()
                    .copied()
                    .filter(|member| {
                        *member != input.route.user
                            && allowed.contains(member)
                            && unique.insert(*member)
                    })
                    .collect();
                if users.is_empty() {
                    return Ok(View::default());
                }
                let (_, activities) = self.read(&users, None).await?;
                Ok(View {
                    activities,
                    observation: None,
                })
            }
            _ => Ok(View::default()),
        }
    }

    async fn observe(
        &self,
        subject: Uuid,
        route: Route,
        lifetime: Duration,
    ) -> Result<View<'_>, PresenceUnavailable> {
        let (sender, updates) = watch::channel(None);
        self.watchers()
            .entry(subject)
            .or_default()
            .insert(route.connection, Subscriber::Detail(sender));
        let mut observation = Observation {
            presence: self,
            subject,
            route,
            revision: 0,
            updates,
        };
        match self.read(&[subject], Some((route, lifetime))).await {
            Ok((revision, mut activities)) if !activities.is_empty() => {
                observation.revision = revision;
                // The subscription supplies new states for Direct; a lease is only a
                // useful display deadline for a one-off Group snapshot.
                activities[0].expires_in_ms = None;
                Ok(View {
                    activities,
                    observation: Some(observation),
                })
            }
            result => {
                observation.close().await;
                result.map(|_| View::default())
            }
        }
    }

    pub async fn sidebar_peers(
        &self,
        catalog: &mut DirectCatalog,
        dialogs: &[Uuid],
        actor: Uuid,
        token: &str,
    ) -> Result<(Vec<Uuid>, bool), PresenceUnavailable> {
        let now = Instant::now();
        let unknown = dialogs.iter().any(|id| !catalog.peers.contains_key(id));
        let can_scan = catalog
            .last_scan
            .is_none_or(|last| now.duration_since(last) >= CATALOG_SCAN_INTERVAL);
        if unknown && can_scan {
            catalog.last_scan = Some(now);
            if catalog.complete {
                catalog.cursor = None;
                catalog.complete = false;
            }
            for _ in 0..MAX_LIST_SCAN_PAGES {
                let page = self
                    .audience
                    .direct_page(actor, token, catalog.cursor.as_deref())
                    .await?;
                catalog.peers.extend(page.peers);
                catalog.complete = page.next.is_none();
                catalog.cursor = page.next;
                if catalog.complete || dialogs.iter().all(|id| catalog.peers.contains_key(id)) {
                    break;
                }
            }
        }
        let subjects = dialogs
            .iter()
            .filter_map(|id| catalog.peers.get(id).copied())
            .collect::<HashSet<_>>();
        let needs_more = (!catalog.complete || !can_scan)
            && dialogs.iter().any(|id| !catalog.peers.contains_key(id));
        if catalog.peers.len() > MAX_CACHED_DIRECTS {
            catalog.peers.retain(|id, _| dialogs.contains(id));
        }
        Ok((subjects.into_iter().collect(), needs_more))
    }

    pub async fn observe_list(
        &self,
        subjects: Vec<Uuid>,
        route: Route,
        lifetime: Duration,
    ) -> Result<(Vec<Activity>, ListObservation<'_>), PresenceUnavailable> {
        let updates = Arc::new(ListUpdates::default());
        {
            let mut watchers = self.watchers();
            for subject in &subjects {
                watchers
                    .entry(*subject)
                    .or_default()
                    .insert(route.connection, Subscriber::List(updates.clone()));
            }
        }
        let mut observation = ListObservation {
            presence: self,
            route,
            subjects,
            revision: 0,
            updates,
        };
        match self
            .registry
            .snapshot(&observation.subjects, Some((route, lifetime)))
            .await
        {
            Ok(snapshot) => {
                observation.revision = snapshot.revision;
                Ok((snapshot.activities, observation))
            }
            Err(error) => {
                observation.close().await;
                Err(error)
            }
        }
    }

    async fn read(
        &self,
        users: &[Uuid],
        watcher: Option<(Route, Duration)>,
    ) -> Result<(u64, Vec<Activity>), PresenceUnavailable> {
        // Read volatile state first: a batch can be saved and acknowledged while
        // these reads run. What disappears from Valkey is then visible in Profile.
        let snapshot = self.registry.snapshot(users, watcher).await?;
        let saved = self.saved.read(users).await?;
        let activities = snapshot
            .activities
            .into_iter()
            .filter_map(|mut activity| {
                let last_seen = saved.get(&activity.user_id)?;
                if !activity.online {
                    activity.last_seen_at = activity.last_seen_at.max(*last_seen);
                }
                Some(activity)
            })
            .collect();
        Ok((snapshot.revision, activities))
    }

    pub fn deliver(&self, update: Change) {
        if let Some(watchers) = self.watchers().get(&update.activity.user_id) {
            for watcher in watchers.values() {
                match watcher {
                    Subscriber::Detail(sender) => {
                        sender.send_replace(Some(update));
                    }
                    Subscriber::List(updates) => {
                        updates
                            .pending
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(update.activity.user_id, update);
                        updates.ready.notify_one();
                    }
                }
            }
        }
    }

    pub async fn flush(&self) -> Result<(), PresenceUnavailable> {
        let claim = Uuid::now_v7();
        let records = self.registry.collect(claim).await?;
        if !records.is_empty() {
            self.saved.record(&records).await?;
            self.registry.confirm(claim, &records).await?;
        }
        Ok(())
    }

    fn watchers(&self) -> MutexGuard<'_, Watchers> {
        self.watchers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn detach(&self, route: Route, subjects: &[Uuid]) {
        let mut watchers = self.watchers();
        for subject in subjects {
            if let Some(current) = watchers.get_mut(subject) {
                current.remove(&route.connection);
                if current.is_empty() {
                    watchers.remove(subject);
                }
            }
        }
    }
}

impl ListObservation<'_> {
    pub async fn next(&mut self) -> Vec<Activity> {
        loop {
            self.updates.ready.notified().await;
            let items = self
                .updates
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .drain()
                .filter_map(|(_, change)| {
                    (change.revision > self.revision).then_some(change.activity)
                })
                .collect::<Vec<_>>();
            if !items.is_empty() {
                return items;
            }
        }
    }

    pub async fn close(mut self) {
        let subjects = std::mem::take(&mut self.subjects);
        self.presence.detach(self.route, &subjects);
        if self
            .presence
            .registry
            .unwatch(&subjects, self.route)
            .await
            .is_err()
        {
            tracing::debug!("websocket_presence_list_unwatch_unavailable");
        }
    }
}

impl Drop for ListObservation<'_> {
    fn drop(&mut self) {
        self.presence.detach(self.route, &self.subjects);
    }
}

impl Observation<'_> {
    pub async fn next(&mut self) -> Option<Activity> {
        while self.updates.changed().await.is_ok() {
            if let Some(change) = *self.updates.borrow_and_update()
                && change.revision > self.revision
            {
                self.revision = change.revision;
                return Some(change.activity);
            }
        }
        None
    }

    pub async fn close(self) {
        let (presence, subject, route) = (self.presence, self.subject, self.route);
        drop(self);
        if presence.registry.unwatch(&[subject], route).await.is_err() {
            tracing::debug!("websocket_presence_unwatch_unavailable");
        }
    }
}

impl Drop for Observation<'_> {
    fn drop(&mut self) {
        self.presence.detach(self.route, &[self.subject]);
    }
}
