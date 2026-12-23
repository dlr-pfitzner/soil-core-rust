use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::task::Poll;

use async_trait::async_trait;

use crate::components::path::{join, starts_with, strip_prefix};
use crate::components::roles::distribute_filtered;
use crate::components::{
    AsyncDistributor, AsyncObservable, AsyncProvider, AsyncReceiver, AsyncRequester, AsyncStorage,
    AsyncSubscriber, ComponentError,
};
use crate::storage::Query;
use crate::subscriptions::SubscriptionTree;
use crate::{Path, SampleTree};

#[derive(Clone, Default)]
pub struct ComponentRoles {
    pub receiver: Option<Arc<dyn AsyncReceiver>>,
    pub provider: Option<Arc<dyn AsyncProvider>>,
    pub storage: Option<Arc<dyn AsyncStorage>>,
    pub distributor: Option<Arc<dyn AsyncDistributor>>,
    pub observable: Option<Arc<dyn AsyncObservable>>,
    pub requester: Option<Arc<dyn AsyncRequester>>,
    pub subscriber: Option<Arc<dyn AsyncSubscriber>>,
}

impl ComponentRoles {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn normalized(mut self) -> Self {
        if let Some(storage) = &self.storage {
            if self.receiver.is_none() {
                self.receiver = Some(storage.clone());
            }
            if self.provider.is_none() {
                self.provider = Some(storage.clone());
            }
        }
        if self.distributor.is_none()
            && let Some(observable) = &self.observable
        {
            self.distributor = Some(observable.clone());
        }
        self
    }

    fn has_role(&self) -> bool {
        self.receiver.is_some()
            || self.provider.is_some()
            || self.distributor.is_some()
            || self.requester.is_some()
            || self.subscriber.is_some()
    }
}

#[derive(Clone)]
struct Mount {
    path: Path,
    roles: ComponentRoles,
    prefix_receiver: Arc<PrefixReceiver>,
    prefix_provider: Arc<PrefixProvider>,
    prefix_observable: Arc<PrefixObservable>,
}

#[derive(Clone)]
struct Target {
    mount: Mount,
    path: Path,
    depth: Option<u64>,
    relative: Path,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

async fn join_all<T>(futures: Vec<BoxFuture<'_, T>>) -> Vec<T> {
    let mut futures = futures;
    let mut outputs = std::iter::repeat_with(|| None)
        .take(futures.len())
        .collect::<Vec<Option<T>>>();
    poll_fn(move |context| {
        for (future, output) in futures.iter_mut().zip(outputs.iter_mut()) {
            if output.is_some() {
                continue;
            }
            if let Poll::Ready(value) = future.as_mut().poll(context) {
                *output = Some(value);
            }
        }
        if outputs.iter().any(Option::is_none) {
            Poll::Pending
        } else {
            Poll::Ready(
                outputs
                    .iter_mut()
                    .map(|output| output.take().expect("completed output missing"))
                    .collect(),
            )
        }
    })
    .await
}

async fn join_results<T>(
    futures: Vec<BoxFuture<'_, Result<T, ComponentError>>>,
) -> Result<Vec<T>, ComponentError> {
    let mut values = Vec::with_capacity(futures.len());
    for result in join_all(futures).await {
        values.push(result?);
    }
    Ok(values)
}

struct CompositeInner {
    mounts: StdMutex<Vec<Mount>>,
    subscriptions: StdMutex<SubscriptionTree>,
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
    provider: StdMutex<Option<Arc<dyn AsyncProvider>>>,
    observable: StdMutex<Option<Arc<dyn AsyncObservable>>>,
}

#[derive(Clone)]
pub struct CompositeComponent {
    inner: Arc<CompositeInner>,
}

impl Default for CompositeComponent {
    fn default() -> Self {
        Self::new()
    }
}

impl CompositeComponent {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(CompositeInner {
                mounts: StdMutex::new(Vec::new()),
                subscriptions: StdMutex::new(SubscriptionTree::new()),
                receiver: StdMutex::new(None),
                provider: StdMutex::new(None),
                observable: StdMutex::new(None),
            }),
        }
    }

    pub fn paths(&self) -> Vec<Path> {
        self.inner
            .mounts
            .lock()
            .expect("mount lock poisoned")
            .iter()
            .map(|mount| mount.path.clone())
            .collect()
    }

    pub fn component(&self, path: &Path) -> Option<ComponentRoles> {
        self.inner
            .mounts
            .lock()
            .expect("mount lock poisoned")
            .iter()
            .find(|mount| mount.path == *path)
            .map(|mount| mount.roles.clone())
    }

    pub fn mount(
        &self,
        path: Path,
        roles: ComponentRoles,
        filtered: bool,
    ) -> Result<(), ComponentError> {
        if path.is_empty() {
            return Err(composition_error("the mount path must not be empty"));
        }
        let roles = roles.normalized();
        if !roles.has_role() {
            return Err(composition_error(
                "the component implements none of the component roles",
            ));
        }
        let mut mounts = self.inner.mounts.lock().expect("mount lock poisoned");
        for other in mounts.iter() {
            if starts_with(&path, &other.path) || starts_with(&other.path, &path) {
                return Err(composition_error(format!(
                    "the mount path {path} overlaps with {}",
                    other.path
                )));
            }
        }
        let mount = Mount {
            prefix_receiver: Arc::new(PrefixReceiver {
                composite: Arc::downgrade(&self.inner),
                mount: path.clone(),
                filtered,
            }),
            prefix_provider: Arc::new(PrefixProvider {
                composite: Arc::downgrade(&self.inner),
                mount: path.clone(),
            }),
            prefix_observable: Arc::new(PrefixObservable {
                composite: Arc::downgrade(&self.inner),
                mount: path.clone(),
                subscriptions: StdMutex::new(SubscriptionTree::new()),
                receiver: StdMutex::new(None),
                rules: StdMutex::new(Vec::new()),
            }),
            path,
            roles: roles.clone(),
        };
        let result = (|| {
            if let Some(distributor) = &roles.distributor {
                distributor.set_receiver(Some(mount.prefix_receiver.clone()))?;
            }
            if let Some(requester) = &roles.requester {
                requester.set_provider(Some(mount.prefix_provider.clone()))?;
            }
            if let Some(subscriber) = &roles.subscriber {
                subscriber.set_observable(Some(mount.prefix_observable.clone()))?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            if let Some(distributor) = &roles.distributor {
                let _ = distributor.set_receiver(None);
            }
            if let Some(requester) = &roles.requester {
                let _ = requester.set_provider(None);
            }
            if let Some(subscriber) = &roles.subscriber {
                let _ = subscriber.set_observable(None);
            }
            return Err(error);
        }
        mounts.push(mount);
        Ok(())
    }

    pub async fn unmount(&self, path: &Path) -> Result<Option<ComponentRoles>, ComponentError> {
        let mount = {
            let mut mounts = self.inner.mounts.lock().expect("mount lock poisoned");
            let Some(index) = mounts.iter().position(|mount| mount.path == *path) else {
                return Ok(None);
            };
            mounts.remove(index)
        };
        if let Some(distributor) = &mount.roles.distributor {
            distributor.set_receiver(None)?;
        }
        if let Some(requester) = &mount.roles.requester {
            requester.set_provider(None)?;
        }
        if let Some(subscriber) = &mount.roles.subscriber {
            subscriber.set_observable(None)?;
            let observable = self.observable();
            if let Some(observable) = observable {
                observable.delete_rules(mount.path.clone(), None).await?;
            }
        }
        Ok(Some(mount.roles))
    }

    pub fn set_receiver(
        &self,
        receiver: Option<Arc<dyn AsyncReceiver>>,
    ) -> Result<(), ComponentError> {
        *self.inner.receiver.lock().expect("receiver lock poisoned") = receiver;
        Ok(())
    }

    pub fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.inner
            .receiver
            .lock()
            .expect("receiver lock poisoned")
            .clone()
    }

    pub fn set_provider(
        &self,
        provider: Option<Arc<dyn AsyncProvider>>,
    ) -> Result<(), ComponentError> {
        *self.inner.provider.lock().expect("provider lock poisoned") = provider;
        Ok(())
    }

    pub fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        self.inner
            .provider
            .lock()
            .expect("provider lock poisoned")
            .clone()
    }

    pub fn set_observable(
        &self,
        observable: Option<Arc<dyn AsyncObservable>>,
    ) -> Result<(), ComponentError> {
        *self
            .inner
            .observable
            .lock()
            .expect("observable lock poisoned") = observable;
        Ok(())
    }

    pub fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        self.inner
            .observable
            .lock()
            .expect("observable lock poisoned")
            .clone()
    }

    pub async fn resubscribe(&self) -> Result<(), ComponentError> {
        if self.observable().is_none() {
            return Err(composition_error(
                "the composite has no observable to subscribe to",
            ));
        }
        let mounts = self
            .inner
            .mounts
            .lock()
            .expect("mount lock poisoned")
            .clone();
        for mount in mounts {
            if mount.roles.subscriber.is_some() {
                mount.prefix_observable.resubscribe().await?;
            }
        }
        Ok(())
    }

    pub async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let mut work: Vec<BoxFuture<'_, Result<(), ComponentError>>> = Vec::new();
        for target in self.targets(&path, None) {
            let Some(subtree) = tree.existing_node(&target.relative).cloned() else {
                continue;
            };
            let receiver = target.mount.roles.receiver.clone();
            if let Some(receiver) = receiver.clone() {
                let subtree = subtree.clone();
                let path = target.path.clone();
                work.push(Box::pin(
                    async move { receiver.accept(subtree, path).await },
                ));
            }
            if target.mount.roles.subscriber.is_some() {
                let subscription_receiver = target.mount.prefix_observable.receiver();
                if !optional_ptr_eq(&receiver, &subscription_receiver) {
                    let observable = target.mount.prefix_observable.clone();
                    let path = target.path.clone();
                    work.push(Box::pin(async move {
                        observable.distribute(subtree, path).await
                    }));
                }
            }
        }
        join_results(work).await?;
        Ok(())
    }

    pub async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        let targets: Vec<_> = self
            .targets(&query.path, query.depth)
            .into_iter()
            .filter(|target| target.mount.roles.provider.is_some())
            .collect();
        let mut work: Vec<BoxFuture<'_, Result<(Path, SampleTree), ComponentError>>> = Vec::new();
        for target in targets {
            let provider = target.mount.roles.provider.expect("filtered provider");
            let relative = target.relative.clone();
            let mut target_query = query.clone();
            target_query.path = target.path;
            target_query.depth = target.depth;
            work.push(Box::pin(async move {
                let tree = provider.read(target_query).await?;
                Ok((relative, tree))
            }));
        }
        let mut result = SampleTree::empty();
        for (relative, tree) in join_results(work).await? {
            if relative.is_empty() {
                return Ok(tree);
            }
            result.merge_at_path(&tree, &relative);
        }
        Ok(result)
    }

    pub async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        let mut work: Vec<BoxFuture<'_, Result<(), ComponentError>>> = Vec::new();
        for target in self.targets(&query.path, query.depth) {
            let Some(storage) = target.mount.roles.storage.clone() else {
                continue;
            };
            let mut target_query = query.clone();
            target_query.path = target.path;
            target_query.depth = target.depth;
            work.push(Box::pin(async move { storage.delete(target_query).await }));
        }
        join_results(work).await?;
        Ok(())
    }

    pub async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.inner
            .subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .include(&path, depth);
        self.forward_rules(RuleKind::Include, path, depth).await
    }

    pub async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.inner
            .subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .exclude(&path, depth);
        self.forward_rules(RuleKind::Exclude, path, depth).await
    }

    pub async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        self.inner
            .subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .delete_rules(&path, depth);
        self.forward_rules(RuleKind::Delete, path, depth).await
    }

    pub fn is_subscribed(&self, path: &Path) -> bool {
        self.inner
            .subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .is_subscribed(path)
    }

    pub fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        self.inner
            .subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .reduce(tree, path)
    }

    pub async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        distribute_filtered(self, tree, path).await
    }

    fn targets(&self, path: &Path, depth: Option<u64>) -> Vec<Target> {
        let mounts = self.inner.mounts.lock().expect("mount lock poisoned");
        let mut targets = Vec::new();
        for mount in mounts.iter() {
            if starts_with(path, &mount.path) {
                targets.push(Target {
                    mount: mount.clone(),
                    path: strip_prefix(path, &mount.path),
                    depth,
                    relative: Path::empty(),
                });
            } else if starts_with(&mount.path, path) {
                let relative = strip_prefix(&mount.path, path);
                if depth.is_some_and(|depth| depth < relative.len() as u64) {
                    continue;
                }
                let remaining = depth.map(|depth| depth - relative.len() as u64);
                targets.push(Target {
                    mount: mount.clone(),
                    path: Path::empty(),
                    depth: remaining,
                    relative,
                });
            }
        }
        targets
    }

    async fn forward_rules(
        &self,
        kind: RuleKind,
        path: Path,
        depth: Option<u64>,
    ) -> Result<(), ComponentError> {
        let mut work: Vec<BoxFuture<'_, Result<(), ComponentError>>> = Vec::new();
        for target in self.targets(&path, depth) {
            let Some(observable) = target.mount.roles.observable.clone() else {
                continue;
            };
            let path = target.path;
            let depth = target.depth;
            work.push(Box::pin(async move {
                match kind {
                    RuleKind::Include => observable.include(path, depth).await,
                    RuleKind::Exclude => observable.exclude(path, depth).await,
                    RuleKind::Delete => observable.delete_rules(path, depth).await,
                }
            }));
        }
        join_results(work).await?;
        Ok(())
    }
}

struct PrefixReceiver {
    composite: Weak<CompositeInner>,
    mount: Path,
    filtered: bool,
}

#[async_trait]
impl AsyncReceiver for PrefixReceiver {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        let Some(inner) = self.composite.upgrade() else {
            return Ok(());
        };
        let composite = CompositeComponent { inner };
        let path = join(&self.mount, &path);
        if self.filtered {
            return composite.distribute(tree, path).await;
        }
        let Some(receiver) = composite.receiver() else {
            return Ok(());
        };
        receiver.accept(tree, path).await
    }
}

struct PrefixProvider {
    composite: Weak<CompositeInner>,
    mount: Path,
}

#[async_trait]
impl AsyncProvider for PrefixProvider {
    async fn read(&self, mut query: Query) -> Result<SampleTree, ComponentError> {
        let inner = self
            .composite
            .upgrade()
            .ok_or_else(|| composition_error("the composite is no longer available"))?;
        let composite = CompositeComponent { inner };
        let provider = composite.provider().ok_or_else(|| {
            composition_error("the composite has no provider to request data from")
        })?;
        query.path = join(&self.mount, &query.path);
        provider.read(query).await
    }
}

#[derive(Clone, Copy)]
enum RuleKind {
    Include,
    Exclude,
    Delete,
}

#[derive(Clone)]
struct Rule {
    kind: RuleKind,
    path: Path,
    depth: Option<u64>,
}

struct PrefixObservable {
    composite: Weak<CompositeInner>,
    mount: Path,
    subscriptions: StdMutex<SubscriptionTree>,
    receiver: StdMutex<Option<Arc<dyn AsyncReceiver>>>,
    rules: StdMutex<Vec<Rule>>,
}

impl PrefixObservable {
    fn peer(&self) -> Result<Arc<dyn AsyncObservable>, ComponentError> {
        let inner = self
            .composite
            .upgrade()
            .ok_or_else(|| composition_error("the composite is no longer available"))?;
        CompositeComponent { inner }
            .observable()
            .ok_or_else(|| composition_error("the composite has no observable to subscribe to"))
    }

    async fn resubscribe(&self) -> Result<(), ComponentError> {
        let peer = self.peer()?;
        peer.delete_rules(self.mount.clone(), None).await?;
        let rules = self.rules.lock().expect("rule lock poisoned").clone();
        for rule in rules {
            let path = join(&self.mount, &rule.path);
            match rule.kind {
                RuleKind::Include => peer.include(path, rule.depth).await?,
                RuleKind::Exclude => peer.exclude(path, rule.depth).await?,
                RuleKind::Delete => peer.delete_rules(path, rule.depth).await?,
            }
        }
        Ok(())
    }
}

#[async_trait]
impl AsyncDistributor for PrefixObservable {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        *self.receiver.lock().expect("receiver lock poisoned") = receiver;
        Ok(())
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        self.receiver
            .lock()
            .expect("receiver lock poisoned")
            .clone()
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        distribute_filtered(self, tree, path).await
    }
}

#[async_trait]
impl AsyncObservable for PrefixObservable {
    async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        let peer = self.peer()?;
        self.subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .include(&path, depth);
        self.rules.lock().expect("rule lock poisoned").push(Rule {
            kind: RuleKind::Include,
            path: path.clone(),
            depth,
        });
        peer.include(join(&self.mount, &path), depth).await
    }

    async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        let peer = self.peer()?;
        self.subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .exclude(&path, depth);
        self.rules.lock().expect("rule lock poisoned").push(Rule {
            kind: RuleKind::Exclude,
            path: path.clone(),
            depth,
        });
        peer.exclude(join(&self.mount, &path), depth).await
    }

    async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        let peer = self.peer()?;
        self.subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .delete_rules(&path, depth);
        {
            let mut rules = self.rules.lock().expect("rule lock poisoned");
            if depth.is_none() {
                rules.retain(|rule| !starts_with(&rule.path, &path));
            } else {
                rules.push(Rule {
                    kind: RuleKind::Delete,
                    path: path.clone(),
                    depth,
                });
            }
        }
        peer.delete_rules(join(&self.mount, &path), depth).await
    }

    fn is_subscribed(&self, path: &Path) -> bool {
        self.subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .is_subscribed(path)
    }

    fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        self.subscriptions
            .lock()
            .expect("subscription lock poisoned")
            .reduce(tree, path)
    }
}

#[async_trait]
impl AsyncReceiver for CompositeComponent {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        CompositeComponent::accept(self, tree, path).await
    }
}

#[async_trait]
impl AsyncProvider for CompositeComponent {
    async fn read(&self, query: Query) -> Result<SampleTree, ComponentError> {
        CompositeComponent::read(self, query).await
    }
}

#[async_trait]
impl AsyncStorage for CompositeComponent {
    async fn delete(&self, query: Query) -> Result<(), ComponentError> {
        CompositeComponent::delete(self, query).await
    }
}

#[async_trait]
impl AsyncDistributor for CompositeComponent {
    fn set_receiver(&self, receiver: Option<Arc<dyn AsyncReceiver>>) -> Result<(), ComponentError> {
        CompositeComponent::set_receiver(self, receiver)
    }

    fn receiver(&self) -> Option<Arc<dyn AsyncReceiver>> {
        CompositeComponent::receiver(self)
    }

    async fn distribute(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        CompositeComponent::distribute(self, tree, path).await
    }
}

impl AsyncRequester for CompositeComponent {
    fn set_provider(&self, provider: Option<Arc<dyn AsyncProvider>>) -> Result<(), ComponentError> {
        CompositeComponent::set_provider(self, provider)
    }

    fn provider(&self) -> Option<Arc<dyn AsyncProvider>> {
        CompositeComponent::provider(self)
    }
}

impl AsyncSubscriber for CompositeComponent {
    fn set_observable(
        &self,
        observable: Option<Arc<dyn AsyncObservable>>,
    ) -> Result<(), ComponentError> {
        CompositeComponent::set_observable(self, observable)
    }

    fn observable(&self) -> Option<Arc<dyn AsyncObservable>> {
        CompositeComponent::observable(self)
    }
}

#[async_trait]
impl AsyncObservable for CompositeComponent {
    async fn include(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        CompositeComponent::include(self, path, depth).await
    }

    async fn exclude(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        CompositeComponent::exclude(self, path, depth).await
    }

    async fn delete_rules(&self, path: Path, depth: Option<u64>) -> Result<(), ComponentError> {
        CompositeComponent::delete_rules(self, path, depth).await
    }

    fn is_subscribed(&self, path: &Path) -> bool {
        CompositeComponent::is_subscribed(self, path)
    }

    fn reduce(&self, tree: &SampleTree, path: &Path) -> Option<SampleTree> {
        CompositeComponent::reduce(self, tree, path)
    }
}

fn optional_ptr_eq(
    left: &Option<Arc<dyn AsyncReceiver>>,
    right: &Option<Arc<dyn AsyncReceiver>>,
) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        _ => false,
    }
}

fn composition_error(message: impl Into<String>) -> ComponentError {
    ComponentError::Composition(message.into())
}
