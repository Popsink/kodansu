// Copyright ⓒ 2024-2025 Peter Morgan <peter.james.morgan@gmail.com>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use kodansu_sans_io::RequestApiVersion;
use kodansu_sans_io::acl::Operation;
use kodansu_sans_io::acl::Resource;
use kodansu_sans_io::create_topics_request::CreatableTopic;
use kodansu_sans_io::metadata_response::MetadataResponseTopic;
use kodansu_sans_io::{ApiKey, ErrorCode};
use kodansu_sans_io::{MetadataRequest, MetadataResponse};
use rama::Context;
use rama::Service;

use crate::Storage;
use crate::TopicId;
use crate::validation;
use crate::{Error, Result};
use crate::{authorized, enforcing};

/// Answer a name that cannot be a topic with `INVALID_TOPIC_EXCEPTION` rather
/// than `UNKNOWN_TOPIC_OR_PARTITION` (#579), which is what Kafka's
/// `KafkaApis.getTopicMetadata` does with `Topic.validate`.
///
/// The distinction is not cosmetic: "unknown" tells a client the topic is
/// merely absent, so it retries, or waits for someone else to create it, or
/// asks for it to be auto-created — none of which can ever succeed for a name
/// the broker will always refuse.
///
/// Only an entry the engine reported unknown is relabelled. A topic that exists
/// is answered on its own terms whatever it is called: a name stored before
/// #443 started validating creations is still readable, and still deletable.
fn refuse_malformed_name(topic: MetadataResponseTopic) -> MetadataResponseTopic {
    match topic.name.as_deref() {
        Some(name)
            if topic.error_code == i16::from(ErrorCode::UnknownTopicOrPartition)
                && validation::topic_name(name).is_err() =>
        {
            topic.error_code(ErrorCode::InvalidTopicException.into())
        }

        _ => topic,
    }
}

/// The topics a request asks about, as the engine reads them: `None` for every
/// topic, and `Some` — empty or not — for exactly the topics listed.
///
/// The wire gives an empty list two meanings (#593). At v0 the list is not
/// nullable, so `[]` is the only way to ask for every topic; from v1 `null`
/// asks for every topic and `[]` asks for none, which is what a client sends
/// when it wants the broker list alone — at bootstrap, from
/// `describeCluster`, before it has used a topic. Answering that `[]` with the
/// whole cluster made `Metadata` 87 % of the bytes one fleet sent, and showed
/// every tenant every other tenant's topics.
///
/// No version in the context means the request was built in process, where the
/// client encodes at the latest version, so `[]` keeps its v1+ meaning.
fn resolve_topics<T>(topics: Option<Vec<T>>, version: Option<RequestApiVersion>) -> Option<Vec<T>> {
    match topics {
        Some(topics) if topics.is_empty() && version == Some(RequestApiVersion(0)) => None,
        topics => topics,
    }
}

/// Answers `Metadata` with this node as the only broker, and the topics asked
/// about — auto-creating the unknown ones when both the broker and the request
/// allow it, and hiding or refusing those the principal may not `DESCRIBE`.
/// ```
/// use rama::layer::MapStateLayer;
/// use rama::{Context, Layer as _, Service as _};
/// use kodansu_storage::{MetadataService, StorageContainer};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), kodansu_storage::Error> {
/// let listener = url::Url::parse("tcp://localhost:9092")?;
/// let engine = StorageContainer::builder().cluster_id("tansu").node_id(111);
/// let engine = engine.advertised_listener(listener);
/// let engine = engine.storage(url::Url::parse("memory://tansu/")?).build().await?;
/// let metadata = MapStateLayer::new(|_| engine).into_layer(MetadataService);
///
/// let asked = kodansu_sans_io::MetadataRequest::default().allow_auto_topic_creation(Some(false));
/// let asked = asked.include_cluster_authorized_operations(Some(false));
/// let asked = asked.include_topic_authorized_operations(Some(false));
/// let brokers_only = asked.topics(Some(vec![]));
/// let answered = metadata.serve(Context::default(), brokers_only).await?;
///
/// let [this_node] = answered.brokers.as_deref().unwrap_or_default() else {
///     panic!("a single-node cluster lists one broker")
/// };
/// assert_eq!(("localhost", 9092), (this_node.host.as_str(), this_node.port));
/// assert_eq!((111, None), (this_node.node_id, this_node.rack.as_deref()));
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MetadataService;

impl ApiKey for MetadataService {
    const KEY: i16 = MetadataRequest::KEY;
}

impl<G> Service<G, MetadataRequest> for MetadataService
where
    G: Storage,
{
    type Response = MetadataResponse;
    type Error = Error;

    #[tracing::instrument(skip(state, request))]
    async fn serve(
        &self,
        state: Context<G>,
        request: MetadataRequest,
    ) -> Result<Self::Response, Self::Error> {
        let allow_auto_topic_creation = request.allow_auto_topic_creation == Some(true);

        let version = state.get::<RequestApiVersion>().copied();
        let topics: Option<Vec<TopicId>> = resolve_topics(request.topics, version)
            .map(|asked| asked.iter().map(Into::into).collect());

        let reading = state.state().metadata(topics.as_deref());
        let mut response = reading.await.inspect_err(|err| tracing::error!(?err))?;

        // Auto-create any explicitly-named topic that came back unknown, when
        // both the broker policy and the request opt in (Kafka
        // `auto.create.topics.enable` AND `allowAutoTopicCreation`). Creation is
        // idempotent: a topic another replica raced us to create surfaces as
        // `TopicAlreadyExists` and is treated as success. Only named topics are
        // eligible — an unknown topic-id cannot be created.
        let auto_create = state.state().auto_create_topic_config();

        if auto_create.enable && allow_auto_topic_creation {
            let unknown = i16::from(ErrorCode::UnknownTopicOrPartition);

            let to_create = response
                .topics()
                .iter()
                .filter(|topic| topic.error_code == unknown)
                .filter_map(|topic| topic.name.clone())
                // A malformed name is never offered to auto-create (#579).
                // `create_topic` would refuse it anyway — it is the creation
                // choke point that validates (#443) — but the refusal would
                // arrive as a `warn!` in the broker's log while the client read
                // `UNKNOWN_TOPIC_OR_PARTITION` and kept asking.
                .filter(|name| validation::topic_name(name).is_ok())
                .collect::<Vec<_>>();

            if !to_create.is_empty() {
                // No broker-level config defaults are applied here: the engine
                // injects them inside `create_topic`, the single creation choke
                // point, precisely because this path builds its own
                // `CreatableTopic` and silently bypassed the injection while it
                // lived in the `CreateTopics` service (#225).
                for name in to_create {
                    let creatable = CreatableTopic::default()
                        .name(name.clone())
                        .num_partitions(auto_create.num_partitions)
                        .replication_factor(auto_create.replication_factor)
                        .assignments(Some([].into()))
                        .configs(Some([].into()));

                    match state.state().create_topic(creatable, false).await {
                        Ok(_) | Err(Error::Api(ErrorCode::TopicAlreadyExists)) => {}
                        Err(err) => tracing::warn!(?err, %name, "auto-create topic failed"),
                    }
                }

                // Re-read so the response reflects the freshly created topics.
                let rereading = state.state().metadata(topics.as_deref());
                response = rereading.await.inspect_err(|err| tracing::error!(?err))?;
            }
        }

        let answer = MetadataResponse::default().throttle_time_ms(Some(0));
        let answer = answer.brokers(Some(response.brokers().to_vec()));
        let answer = answer.cluster_id(response.cluster().map(String::from));
        let answer = answer.controller_id(response.controller());

        // Metadata is where a namespace leaks (#363). Refusing to *read* a
        // topic still leaves its name visible here, and on a mutualised fleet
        // the list of topics is the list of tenants.
        //
        // The two shapes are answered differently, as Kafka answers them:
        //
        // - **asked for by name**, the topic is reported with
        //   `TOPIC_AUTHORIZATION_FAILED`, because a client that named it is
        //   owed an answer about it and silence reads as "does not exist" —
        //   which sends it to create the topic instead of fixing its ACLs;
        // - **listing everything** (`topics` absent), an unauthorized topic is
        //   simply **omitted**. There is no client expectation to violate, and
        //   returning an entry per refused topic would enumerate the namespace
        //   as thoroughly as returning them.
        let named = topics.is_some();
        let mut visible = Vec::with_capacity(response.topics().len());

        for topic in response.topics() {
            let allowed = match topic.name.as_deref() {
                Some(name) => authorized(&state, Resource::Topic, name, Operation::Describe).await,

                // Resolved by id and nameless: an ACL is written on a name, so
                // there is nothing to ask about. Only reachable when
                // authorization is on, where refusing is the answer that
                // cannot leak.
                None => !enforcing(&state),
            };

            if allowed {
                visible.push(refuse_malformed_name(topic.to_owned()));
            } else if named {
                visible.push(
                    topic
                        .to_owned()
                        .error_code(ErrorCode::TopicAuthorizationFailed.into())
                        .partitions(Some([].into())),
                );
            }
        }

        let answer = answer.topics(Some(visible));
        Ok(answer.cluster_authorized_operations(Some(-1)))
    }
}
