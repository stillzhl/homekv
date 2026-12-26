use std::collections::BTreeMap;
use std::sync::Arc;

use super::{
    shard_for_key, Clock, DataCommand, DataError, DataModelLimits, DataModelMetricsSnapshot,
    DataResponse, IdempotencyToken, Mutation, SeededRng, ShardBatch, ShardEngine,
    ShardEngineResult, ShardId, ShardMetrics, SystemClock, LOGICAL_SHARD_COUNT,
};

pub const DEFAULT_SHARD_QUEUE_CAPACITY: usize = 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardStoreMetrics {
    pub key_count: usize,
    pub logical_bytes: usize,
    pub applied_mutations: u64,
    pub overload_rejections: u64,
}

#[derive(Clone)]
pub struct ShardStore {
    shards: Vec<ShardEngine>,
}

impl ShardStore {
    pub fn spawn(queue_capacity: usize) -> Self {
        Self::spawn_with_config(
            queue_capacity,
            DataModelLimits::default(),
            Arc::new(SystemClock),
        )
    }

    pub fn spawn_with_clock(queue_capacity: usize, clock: Arc<dyn Clock>) -> Self {
        Self::spawn_with_config(queue_capacity, DataModelLimits::default(), clock)
    }

    pub fn spawn_with_config(
        queue_capacity: usize,
        limits: DataModelLimits,
        clock: Arc<dyn Clock>,
    ) -> Self {
        assert!(queue_capacity > 0, "shard queue capacity must be positive");
        let shards = (0..LOGICAL_SHARD_COUNT)
            .map(|id| {
                ShardEngine::spawn_with_config(
                    ShardId::new(id).expect("bounded logical shard id"),
                    queue_capacity,
                    limits,
                    Arc::clone(&clock),
                )
            })
            .collect();
        Self { shards }
    }

    pub fn spawn_default() -> Self {
        Self::spawn(DEFAULT_SHARD_QUEUE_CAPACITY)
    }

    fn shard(&self, key: &[u8]) -> &ShardEngine {
        &self.shards[shard_for_key(key).as_u16() as usize]
    }

    fn declared_shard(&self, shard_id: u16) -> ShardEngineResult<&ShardEngine> {
        let shard_id = ShardId::new(shard_id)?;
        Ok(&self.shards[shard_id.as_u16() as usize])
    }

    pub async fn get(&self, key: &[u8]) -> ShardEngineResult<Option<Vec<u8>>> {
        self.shard(key).get(key).await
    }

    pub async fn execute(
        &self,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.shard(op.key()).execute(op).await
    }

    pub async fn try_execute(
        &self,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.shard(op.key()).try_execute(op).await
    }

    pub async fn execute_at(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.shard(op.key()).execute_at(now_ms, token, op).await
    }

    pub async fn try_execute_at(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.shard(op.key()).try_execute_at(now_ms, token, op).await
    }

    #[inline]
    pub fn try_execute_fast_at(
        &self,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        let shard_id = shard_for_key(op.key()).as_u16();
        self.shards[shard_id as usize].try_execute_fast_at_verified(now_ms, token, op)
    }

    #[inline]
    pub fn try_execute_fast_at_on_shard(
        &self,
        shard_id: u16,
        now_ms: u64,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.shards[shard_id as usize].try_execute_fast_at_verified(now_ms, token, op)
    }

    #[inline]
    pub fn get_fast_v2_bytes_into_on_shard(
        &self,
        shard_id: u16,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<ShardEngineResult<bool>> {
        self.shards[shard_id as usize].get_fast_v2_bytes_into_verified(key, out)
    }

    #[inline]
    pub fn get_fast_v2_bytes_into(
        &self,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<ShardEngineResult<bool>> {
        let shard_id = shard_for_key(key).as_u16();
        self.shards[shard_id as usize].get_fast_v2_bytes_into_verified(key, out)
    }

    pub fn get_fast_into(&self, key: &[u8], out: &mut Vec<u8>) -> ShardEngineResult<bool> {
        self.shard(key).get_fast_into(key, out)
    }

    pub fn execute_batch_fast_at(
        &self,
        now_ms: u64,
        ops: Vec<(Option<IdempotencyToken>, DataCommand)>,
    ) -> Vec<ShardEngineResult<Result<DataResponse, DataError>>> {
        if ops.is_empty() {
            return Vec::new();
        }
        if ops.len() == 1 {
            let (token, op) = ops.into_iter().next().expect("single op");
            return vec![self.try_execute_fast_at(now_ms, token, op)];
        }

        let first_shard = shard_for_key(ops[0].1.key()).as_u16();
        let all_same_shard = ops[1..]
            .iter()
            .all(|(_, op)| shard_for_key(op.key()).as_u16() == first_shard);
        if all_same_shard {
            return self.shards[first_shard as usize].execute_batch_fast_at(now_ms, ops);
        }

        let total = ops.len();
        let mut by_shard: BTreeMap<u16, (Vec<usize>, Vec<(Option<IdempotencyToken>, DataCommand)>)> =
            BTreeMap::new();
        for (idx, (token, op)) in ops.into_iter().enumerate() {
            let shard_id = shard_for_key(op.key()).as_u16();
            let entry = by_shard.entry(shard_id).or_default();
            entry.0.push(idx);
            entry.1.push((token, op));
        }

        let mut results: Vec<Option<ShardEngineResult<Result<DataResponse, DataError>>>> =
            vec![None; total];
        for (shard_id, (indices, shard_ops)) in by_shard {
            let shard_results =
                self.shards[shard_id as usize].execute_batch_fast_at(now_ms, shard_ops);
            for (idx, result) in indices.into_iter().zip(shard_results) {
                results[idx] = Some(result);
            }
        }
        results
            .into_iter()
            .map(|item| item.expect("every batch index populated"))
            .collect()
    }

    pub async fn execute_on_shard(
        &self,
        shard_id: u16,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.declared_shard(shard_id)?.execute(op).await
    }

    pub async fn try_execute_on_shard(
        &self,
        shard_id: u16,
        op: DataCommand,
    ) -> ShardEngineResult<Result<DataResponse, DataError>> {
        self.declared_shard(shard_id)?.try_execute(op).await
    }

    pub async fn expire_batch_on_shard(
        &self,
        shard_id: u16,
        as_of_ts_ms: u64,
        keys: Vec<Vec<u8>>,
    ) -> ShardEngineResult<u64> {
        self.declared_shard(shard_id)?
            .expire_batch(as_of_ts_ms, keys)
            .await
    }

    pub async fn collect_expired_on_shard(
        &self,
        shard_id: u16,
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> ShardEngineResult<Vec<Vec<u8>>> {
        self.declared_shard(shard_id)?
            .collect_expired(as_of_ts_ms, max_batch, rng)
            .await
    }

    pub async fn scan_shard_at(
        &self,
        shard_id: u16,
        as_of_ts_ms: u64,
        query: crate::data_plane::ShardScanQuery,
        limits: crate::data_plane::CodecLimitsV2,
    ) -> ShardEngineResult<Result<crate::data_plane::ShardScanPage, crate::data_plane::CodecError>>
    {
        self.declared_shard(shard_id)?
            .scan_shard_at(as_of_ts_ms, query, limits)
            .await
    }

    pub async fn try_scan_shard_at(
        &self,
        shard_id: u16,
        as_of_ts_ms: u64,
        query: crate::data_plane::ShardScanQuery,
        limits: crate::data_plane::CodecLimitsV2,
    ) -> ShardEngineResult<Result<crate::data_plane::ShardScanPage, crate::data_plane::CodecError>>
    {
        self.declared_shard(shard_id)?
            .try_scan_shard_at(as_of_ts_ms, query, limits)
            .await
    }

    pub async fn try_get_on_shard(
        &self,
        shard_id: u16,
        key: &[u8],
    ) -> ShardEngineResult<Option<Vec<u8>>> {
        self.declared_shard(shard_id)?.try_get(key).await
    }

    pub async fn try_put_on_shard(
        &self,
        shard_id: u16,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> ShardEngineResult<()> {
        self.declared_shard(shard_id)?.try_put(key, value).await
    }

    pub async fn try_delete_on_shard(&self, shard_id: u16, key: Vec<u8>) -> ShardEngineResult<()> {
        self.declared_shard(shard_id)?.try_delete(key).await
    }

    pub async fn try_apply_batch_on_shard(
        &self,
        shard_id: u16,
        mutations: Vec<Mutation>,
    ) -> ShardEngineResult<()> {
        let shard_id = ShardId::new(shard_id)?;
        let batch = ShardBatch::new(shard_id, mutations)?;
        self.shards[shard_id.as_u16() as usize]
            .try_apply_batch(batch)
            .await
    }

    pub async fn get_many(&self, keys: &[Vec<u8>]) -> ShardEngineResult<Vec<Option<Vec<u8>>>> {
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            values.push(self.get(key).await?);
        }
        Ok(values)
    }

    pub async fn set_many(
        &self,
        records: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> ShardEngineResult<()> {
        let mut by_shard: BTreeMap<u16, Vec<Mutation>> = BTreeMap::new();
        for (key, value) in records {
            let shard_id = shard_for_key(&key).as_u16();
            let mutation = match value {
                Some(value) => Mutation::Put { key, value },
                None => Mutation::Delete { key },
            };
            by_shard.entry(shard_id).or_default().push(mutation);
        }
        for (shard_id, mutations) in by_shard {
            let shard_id = ShardId::new(shard_id)?;
            let batch = ShardBatch::new(shard_id, mutations)?;
            self.shards[shard_id.as_u16() as usize]
                .apply_batch(batch)
                .await?;
        }
        Ok(())
    }

    pub async fn delete_many(&self, keys: Vec<Vec<u8>>) -> ShardEngineResult<()> {
        self.set_many(keys.into_iter().map(|key| (key, None)).collect())
            .await
    }

    pub async fn metrics(&self) -> ShardEngineResult<ShardStoreMetrics> {
        let mut aggregate = ShardStoreMetrics {
            key_count: 0,
            logical_bytes: 0,
            applied_mutations: 0,
            overload_rejections: 0,
        };
        for shard in &self.shards {
            let metrics = shard.metrics().await?;
            aggregate.key_count += metrics.key_count;
            aggregate.logical_bytes += metrics.logical_bytes;
            aggregate.applied_mutations += metrics.applied_mutations;
            aggregate.overload_rejections += metrics.overload_rejections;
        }
        Ok(aggregate)
    }

    pub async fn metrics_on_shard(&self, shard_id: u16) -> ShardEngineResult<ShardMetrics> {
        self.declared_shard(shard_id)?.metrics().await
    }

    pub async fn metrics_v2_on_shard(
        &self,
        shard_id: u16,
    ) -> ShardEngineResult<DataModelMetricsSnapshot> {
        self.declared_shard(shard_id)?.metrics_v2().await
    }

    pub async fn state_digest_on_shard(&self, shard_id: u16) -> ShardEngineResult<u64> {
        self.declared_shard(shard_id)?.state_digest().await
    }

    pub async fn shutdown(&self) -> ShardEngineResult<()> {
        for shard in &self.shards {
            shard.shutdown().await?;
        }
        Ok(())
    }
}

impl Default for ShardStore {
    fn default() -> Self {
        Self::spawn_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::ShardEngineError;

    fn two_keys_same_shard() -> (Vec<u8>, Vec<u8>) {
        let first = b"adapter-key-a".to_vec();
        let target = shard_for_key(&first);
        for i in 0..100_000u32 {
            let candidate = format!("adapter-key-{i}").into_bytes();
            if candidate != first && shard_for_key(&candidate) == target {
                return (first, candidate);
            }
        }
        panic!("failed to find same-shard test key");
    }

    #[tokio::test]
    async fn existing_api_semantics_route_through_shards() {
        let store = ShardStore::spawn(8);
        let key_a = b"alpha".to_vec();
        let key_b = b"beta".to_vec();

        store
            .set_many(vec![
                (key_a.clone(), Some(b"one".to_vec())),
                (key_b.clone(), Some(b"two".to_vec())),
            ])
            .await
            .unwrap();

        assert_eq!(
            store
                .get_many(&[key_a.clone(), key_b.clone()])
                .await
                .unwrap(),
            vec![Some(b"one".to_vec()), Some(b"two".to_vec())]
        );

        store.delete_many(vec![key_a.clone()]).await.unwrap();
        assert_eq!(store.get(&key_a).await.unwrap(), None);
        assert_eq!(store.get(&key_b).await.unwrap(), Some(b"two".to_vec()));
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn declared_shard_primitives_reject_wrong_shard_before_admission() {
        let store = ShardStore::spawn(8);
        let key = b"declared-shard".to_vec();
        let actual = shard_for_key(&key).as_u16();
        let wrong = (actual + 1) % LOGICAL_SHARD_COUNT;

        assert!(matches!(
            store.try_get_on_shard(wrong, &key).await,
            Err(ShardEngineError::WrongShard { .. })
        ));
        assert!(matches!(
            store
                .try_put_on_shard(wrong, key.clone(), b"value".to_vec())
                .await,
            Err(ShardEngineError::WrongShard { .. })
        ));
        assert_eq!(store.get(&key).await.unwrap(), None);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn same_shard_set_request_uses_atomic_batch_accounting() {
        let store = ShardStore::spawn(8);
        let (key_a, key_b) = two_keys_same_shard();
        let shard = shard_for_key(&key_a);

        store
            .set_many(vec![
                (key_a.clone(), Some(b"one".to_vec())),
                (key_b.clone(), Some(b"two".to_vec())),
            ])
            .await
            .unwrap();

        let metrics = store.shards[shard.as_u16() as usize]
            .metrics()
            .await
            .unwrap();
        assert_eq!(metrics.key_count, 2);
        assert_eq!(metrics.applied_mutations, 2);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn aggregate_metrics_match_public_server_counters() {
        let store = ShardStore::spawn(8);
        store
            .set_many(vec![
                (b"a".to_vec(), Some(b"123".to_vec())),
                (b"bb".to_vec(), Some(b"45".to_vec())),
            ])
            .await
            .unwrap();
        let metrics = store.metrics().await.unwrap();
        assert_eq!(metrics.key_count, 2);
        assert_eq!(metrics.logical_bytes, 1 + 3 + 2 + 2);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fast_path_store_single_same_shard_and_cross_shard_batch() {
        use crate::data_model::{SetCondition, TtlSpec};

        let store = ShardStore::spawn(8);
        let (same_a, same_b) = two_keys_same_shard();
        let other_shard_key = (0..100_000u32)
            .map(|i| format!("cross-shard-{i}").into_bytes())
            .find(|k| shard_for_key(k) != shard_for_key(&same_a))
            .unwrap();

        let set_cmd = |k: Vec<u8>, v: Vec<u8>| DataCommand::Set {
            key: k,
            value: v,
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };

        assert!(matches!(
            store
                .try_execute_fast_at(10, None, set_cmd(same_a.clone(), b"v1".to_vec()))
                .unwrap(),
            Ok(DataResponse::Mutation(_))
        ));
        let mut scratch = Vec::from(b"stale".as_slice());
        assert!(store.get_fast_into(&same_a, &mut scratch).unwrap());
        assert_eq!(scratch, b"v1");
        assert!(!store.get_fast_into(&same_b, &mut scratch).unwrap());
        assert!(scratch.is_empty());

        let same_results = store.execute_batch_fast_at(
            20,
            vec![
                (None, set_cmd(same_a.clone(), b"v2".to_vec())),
                (None, set_cmd(same_b.clone(), b"v3".to_vec())),
                (None, DataCommand::Get { key: same_a.clone() }),
            ],
        );
        assert_eq!(same_results.len(), 3);
        assert_eq!(
            same_results[2].as_ref().unwrap().as_ref().unwrap(),
            &DataResponse::OptBytes(Some(b"v2".to_vec()))
        );

        let cross_results = store.execute_batch_fast_at(
            30,
            vec![
                (None, set_cmd(other_shard_key.clone(), b"x".to_vec())),
                (None, DataCommand::Get { key: same_b.clone() }),
                (None, DataCommand::Get { key: other_shard_key.clone() }),
            ],
        );
        assert_eq!(cross_results.len(), 3);
        assert_eq!(
            cross_results[1].as_ref().unwrap().as_ref().unwrap(),
            &DataResponse::OptBytes(Some(b"v3".to_vec()))
        );
        assert_eq!(
            cross_results[2].as_ref().unwrap().as_ref().unwrap(),
            &DataResponse::OptBytes(Some(b"x".to_vec()))
        );

        store.shutdown().await.unwrap();
        assert_eq!(
            store.get_fast_into(&same_a, &mut scratch),
            Err(ShardEngineError::Closed)
        );
    }
}
