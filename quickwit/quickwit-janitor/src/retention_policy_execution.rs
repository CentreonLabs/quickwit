// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::str::FromStr;

use anyhow::bail;
use futures::TryStreamExt;
use quickwit_actors::ActorContext;
use quickwit_common::pretty::PrettySample;
use quickwit_common::time::now_unix_timestamp_secs;
use quickwit_config::RetentionPolicy;
use quickwit_doc_mapper::tag_pruning::{TagFilterAst, field_tag};
use quickwit_indexing::actors::OTHER_PARTITION_ID;
use quickwit_metastore::{
    ListSplitsQuery, ListSplitsRequestExt, ListSplitsResponseExt, MetastoreServiceStreamSplitsExt,
    SplitMetadata, SplitState,
};
use quickwit_proto::metastore::{
    ListSplitsRequest, MarkSplitsForDeletionRequest, MetastoreService, MetastoreServiceClient,
};
use quickwit_proto::types::{IndexUid, SplitId};
use tracing::{info, warn};

use crate::actors::RetentionPolicyExecutor;

const RETENTION_SECS_TAG_FIELD: &str = "_retention_secs";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TaggedRetentionMode {
    #[default]
    Off,
    DryRun,
    On,
}

impl FromStr for TaggedRetentionMode {
    type Err = anyhow::Error;

    fn from_str(mode_str: &str) -> Result<Self, Self::Err> {
        match mode_str {
            "off" => Ok(Self::Off),
            "dry-run" => Ok(Self::DryRun),
            "on" => Ok(Self::On),
            _ => bail!("unknown tagged retention mode `{mode_str}`"),
        }
    }
}

/// Detect all expired splits based a retention policy and
/// only mark them as `MarkedForDeletion`. Actual split deletion
/// is taken care of by the garbage collector.
///
/// * `index_id` - The target index id.
/// * `metastore` - The metastore managing the target index.
/// * `retention_policy` - The retention policy to used to evaluate the splits.
/// * `ctx_opt` - A context for reporting progress (only useful within quickwit actor).
pub async fn run_execute_retention_policy(
    index_uid: IndexUid,
    metastore: MetastoreServiceClient,
    retention_policy: &RetentionPolicy,
    ctx: &ActorContext<RetentionPolicyExecutor>,
) -> anyhow::Result<Vec<SplitMetadata>> {
    // Select splits that are published and older than the retention period.
    let retention_period = retention_policy.retention_period()?;
    let current_timestamp = now_unix_timestamp_secs();
    let max_retention_timestamp = current_timestamp - retention_period.as_secs() as i64;
    let query = ListSplitsQuery::for_index(index_uid.clone())
        .with_split_state(SplitState::Published)
        .with_max_time_range_end(max_retention_timestamp);

    let list_splits_request = ListSplitsRequest::try_from_list_splits_query(&query)?;
    let (expired_splits, ignored_splits): (Vec<SplitMetadata>, Vec<SplitMetadata>) = ctx
        .protect_future(metastore.list_splits(list_splits_request))
        .await?
        .collect_splits_metadata()
        .await?
        .into_iter()
        .partition(|split_metadata| split_metadata.time_range.is_some());

    if !ignored_splits.is_empty() {
        let ignored_split_ids: Vec<&str> = ignored_splits
            .iter()
            .map(|split_metadata| split_metadata.split_id().as_str())
            .collect();
        warn!(
            index_id=%index_uid.index_id,
            split_ids=?PrettySample::new(&ignored_split_ids, 5),
            "Retention policy could not be applied to {} splits because they lack a timestamp range.",
            ignored_split_ids.len()
        );
    }
    if expired_splits.is_empty() {
        return Ok(expired_splits);
    }
    // Mark the expired splits for deletion.
    let expired_split_ids: Vec<SplitId> = expired_splits
        .iter()
        .map(|split_metadata| split_metadata.split_id.clone())
        .collect();
    info!(
        index_id=%index_uid.index_id,
        split_ids=?PrettySample::new(&expired_split_ids, 5),
        "Marking {} splits for deletion based on retention policy.",
        expired_split_ids.len()
    );
    let mark_splits_for_deletion_request =
        MarkSplitsForDeletionRequest::new(index_uid, expired_split_ids);
    ctx.protect_future(metastore.mark_splits_for_deletion(mark_splits_for_deletion_request))
        .await?;
    Ok(expired_splits)
}

pub async fn run_execute_tagged_retention(
    index_uid: IndexUid,
    metastore: MetastoreServiceClient,
    mode: TaggedRetentionMode,
    ctx: &ActorContext<RetentionPolicyExecutor>,
) -> anyhow::Result<Vec<SplitId>> {
    if mode == TaggedRetentionMode::Off {
        return Ok(Vec::new());
    }
    let current_timestamp = OffsetDateTime::now_utc().unix_timestamp();
    let query = ListSplitsQuery::for_index(index_uid.clone())
        .with_split_state(SplitState::Published)
        .with_tags_filter(TagFilterAst::Tag {
            is_present: true,
            tag: field_tag(RETENTION_SECS_TAG_FIELD),
        });
    let list_splits_request = ListSplitsRequest::try_from_list_splits_query(&query)?;
    let mut splits_stream = ctx
        .protect_future(metastore.list_splits(list_splits_request))
        .await?;
    let mut expired_split_ids: Vec<SplitId> = Vec::new();

    while let Some(list_splits_response) = ctx.protect_future(splits_stream.try_next()).await? {
        for split_metadata in list_splits_response.deserialize_splits_metadata().await? {
            if is_expired(&split_metadata, current_timestamp) {
                expired_split_ids.push(split_metadata.split_id);
            }
        }
    }
    if expired_split_ids.is_empty() {
        return Ok(expired_split_ids);
    }
    if mode == TaggedRetentionMode::DryRun {
        info!(
            index_id=%index_uid.index_id,
            split_ids=?PrettySample::new(&expired_split_ids, 5),
            "dry run: {} splits would be marked for deletion based on their retention tag",
            expired_split_ids.len()
        );
        return Ok(expired_split_ids);
    }
    info!(
        index_id=%index_uid.index_id,
        split_ids=?PrettySample::new(&expired_split_ids, 5),
        "marking {} splits for deletion based on their retention tag",
        expired_split_ids.len()
    );
    let mark_splits_for_deletion_request =
        MarkSplitsForDeletionRequest::new(index_uid, expired_split_ids.clone());
    ctx.protect_future(metastore.mark_splits_for_deletion(mark_splits_for_deletion_request))
        .await?;
    Ok(expired_split_ids)
}

fn is_expired(split_metadata: &SplitMetadata, current_timestamp: i64) -> bool {
    let Some(time_range) = &split_metadata.time_range else {
        return false;
    };
    let Some(retention_secs) = tagged_retention_secs(split_metadata) else {
        return false;
    };
    let Ok(retention_secs) = i64::try_from(retention_secs) else {
        return false;
    };
    *time_range.end() <= current_timestamp.saturating_sub(retention_secs)
}

fn tagged_retention_secs(split_metadata: &SplitMetadata) -> Option<u64> {
    if split_metadata.partition_id == OTHER_PARTITION_ID {
        return None;
    }
    let mut retention_values = split_metadata.tags.iter().filter_map(|tag| {
        tag.strip_prefix(RETENTION_SECS_TAG_FIELD)?
            .strip_prefix(':')
    });
    let retention_value = retention_values.next()?;
    if retention_values.next().is_some() {
        return None;
    }
    retention_value.parse().ok()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::RangeInclusive;

    use quickwit_indexing::TestSandbox;
    use serde_json::json;
    use tokio::sync::watch;

    use super::*;

    fn tag_set(tags: &[&str]) -> BTreeSet<String> {
        tags.iter().map(|tag| tag.to_string()).collect()
    }

    fn make_split_metadata(
        partition_id: u64,
        tags: &[&str],
        time_range: Option<RangeInclusive<i64>>,
    ) -> SplitMetadata {
        SplitMetadata {
            split_id: "split".into(),
            partition_id,
            tags: tag_set(tags),
            time_range,
            ..Default::default()
        }
    }

    async fn list_split_states(
        metastore: &MetastoreServiceClient,
        index_uid: &IndexUid,
    ) -> BTreeMap<BTreeSet<String>, SplitState> {
        let list_splits_request = ListSplitsRequest::try_from_index_uid(index_uid.clone()).unwrap();
        metastore
            .list_splits(list_splits_request)
            .await
            .unwrap()
            .collect_splits()
            .await
            .unwrap()
            .into_iter()
            .map(|split| (split.split_metadata.tags, split.split_state))
            .collect()
    }

    #[test]
    fn test_tagged_retention_mode_from_str() {
        assert_eq!(
            "off".parse::<TaggedRetentionMode>().unwrap(),
            TaggedRetentionMode::Off
        );
        assert_eq!(
            "dry-run".parse::<TaggedRetentionMode>().unwrap(),
            TaggedRetentionMode::DryRun
        );
        assert_eq!(
            "on".parse::<TaggedRetentionMode>().unwrap(),
            TaggedRetentionMode::On
        );
        "true".parse::<TaggedRetentionMode>().unwrap_err();
    }

    #[test]
    fn test_tagged_retention_secs() {
        let test_cases: [(u64, &[&str], Option<u64>); 8] = [
            (
                1,
                &["_retention_secs!", "_retention_secs:604800"],
                Some(604_800),
            ),
            (
                1,
                &[
                    "_retention_expr!",
                    "_retention_expr:service_name:foo",
                    "_retention_secs!",
                    "_retention_secs:604800",
                ],
                Some(604_800),
            ),
            (1, &["_retention_secs!"], None),
            (1, &[], None),
            (
                1,
                &[
                    "_retention_secs!",
                    "_retention_secs:604800",
                    "_retention_secs:1209600",
                ],
                None,
            ),
            (
                OTHER_PARTITION_ID,
                &["_retention_secs!", "_retention_secs:604800"],
                None,
            ),
            (1, &["_retention_secs!", "_retention_secs:7d"], None),
            (1, &["_retention_secs_bis:604800"], None),
        ];
        for (partition_id, tags, expected_retention_secs) in test_cases {
            let split_metadata = make_split_metadata(partition_id, tags, None);
            assert_eq!(
                tagged_retention_secs(&split_metadata),
                expected_retention_secs,
                "partition {partition_id}, tags {tags:?}"
            );
        }
    }

    #[test]
    fn test_is_expired() {
        let current_timestamp = 1_000_000;
        let tags = ["_retention_secs!", "_retention_secs:100"];

        let expired_split = make_split_metadata(1, &tags, Some(0..=999_900));
        assert!(is_expired(&expired_split, current_timestamp));

        let retained_split = make_split_metadata(1, &tags, Some(0..=999_901));
        assert!(!is_expired(&retained_split, current_timestamp));

        let split_without_time_range = make_split_metadata(1, &tags, None);
        assert!(!is_expired(&split_without_time_range, current_timestamp));

        let split_without_retention = make_split_metadata(1, &[], Some(0..=1));
        assert!(!is_expired(&split_without_retention, current_timestamp));

        let split_with_oversized_retention = make_split_metadata(
            1,
            &["_retention_secs!", "_retention_secs:18446744073709551615"],
            Some(0..=1),
        );
        assert!(!is_expired(
            &split_with_oversized_retention,
            current_timestamp
        ));
    }

    #[tokio::test]
    async fn test_tagged_retention_on_partitioned_index() -> anyhow::Result<()> {
        let doc_mapping_yaml = r#"
            field_mappings:
              - name: timestamp
                type: datetime
                input_formats: [unix_timestamp]
                fast: true
              - name: _retention_expr
                type: text
                tokenizer: raw
                stored: false
              - name: _retention_secs
                type: u64
                stored: false
            timestamp_field: timestamp
            partition_key: _retention_secs,_retention_expr
        "#;
        let test_sandbox =
            TestSandbox::create("test-tagged-retention", doc_mapping_yaml, "{}", &[]).await?;
        let ten_days_ago = OffsetDateTime::now_utc().unix_timestamp() - 10 * 86_400;
        test_sandbox
            .add_documents(vec![
                json!({
                    "timestamp": ten_days_ago,
                    "_retention_secs": 604_800,
                    "_retention_expr": "service_name:foo"
                }),
                json!({
                    "timestamp": ten_days_ago,
                    "_retention_secs": 2_592_000,
                    "_retention_expr": "service_name:bar"
                }),
                json!({"timestamp": ten_days_ago}),
            ])
            .await?;
        let metastore = test_sandbox.metastore();
        let index_uid = test_sandbox.index_uid();
        let universe = test_sandbox.universe();
        let (mailbox, _inbox) = universe.create_test_mailbox::<RetentionPolicyExecutor>();
        let (observable_state_tx, _observable_state_rx) = watch::channel(Default::default());
        let ctx = ActorContext::for_test(universe, mailbox, observable_state_tx);

        let seven_days_tags = tag_set(&[
            "_retention_expr!",
            "_retention_expr:service_name:foo",
            "_retention_secs!",
            "_retention_secs:604800",
        ]);
        let thirty_days_tags = tag_set(&[
            "_retention_expr!",
            "_retention_expr:service_name:bar",
            "_retention_secs!",
            "_retention_secs:2592000",
        ]);
        let untagged_tags = tag_set(&["_retention_expr!", "_retention_secs!"]);
        let all_published = BTreeMap::from_iter([
            (seven_days_tags.clone(), SplitState::Published),
            (thirty_days_tags.clone(), SplitState::Published),
            (untagged_tags.clone(), SplitState::Published),
        ]);
        assert_eq!(
            list_split_states(&metastore, &index_uid).await,
            all_published
        );

        let ignored_split_ids = run_execute_tagged_retention(
            index_uid.clone(),
            metastore.clone(),
            TaggedRetentionMode::Off,
            &ctx,
        )
        .await?;
        assert!(ignored_split_ids.is_empty());

        let dry_run_split_ids = run_execute_tagged_retention(
            index_uid.clone(),
            metastore.clone(),
            TaggedRetentionMode::DryRun,
            &ctx,
        )
        .await?;
        assert_eq!(dry_run_split_ids.len(), 1);
        assert_eq!(
            list_split_states(&metastore, &index_uid).await,
            all_published
        );

        let expired_split_ids = run_execute_tagged_retention(
            index_uid.clone(),
            metastore.clone(),
            TaggedRetentionMode::On,
            &ctx,
        )
        .await?;
        assert_eq!(expired_split_ids, dry_run_split_ids);
        assert_eq!(
            list_split_states(&metastore, &index_uid).await,
            BTreeMap::from_iter([
                (seven_days_tags, SplitState::MarkedForDeletion),
                (thirty_days_tags, SplitState::Published),
                (untagged_tags, SplitState::Published),
            ])
        );
        test_sandbox.assert_quit().await;
        Ok(())
    }
}
