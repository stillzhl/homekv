pub mod btree_store;
pub mod mvcc;
pub mod ordered_index;
pub mod shard_engine;
pub mod shard_store;

pub use crate::data_model::{
    Clock, DataCommand, DataError, DataModelLimits, DataModelMetricsSnapshot, DataResponse,
    IdempotencyToken, SeededRng, SimClock, SystemClock,
};
pub use btree_store::BTreeStore;
pub use mvcc::Mvcc;
pub use ordered_index::{
    run_ordered_index_bench, CompactBTreeSeqlockIndex, ConcurrentSkipListSeqlockIndex,
    OrderedIndexBenchReport, OrderedIndexBenchRow, OrderedIndexMetrics, OrderedScanItem,
    OrderedShardIndex, OrderedValueEntry, OrderedWriteOp,
};
pub use shard_engine::{
    shard_for_key, Mutation, ShardBatch, ShardEngine, ShardEngineError, ShardEngineResult, ShardId,
    ShardMetrics, LOGICAL_SHARD_COUNT,
};
pub use shard_store::{ShardStore, ShardStoreMetrics, DEFAULT_SHARD_QUEUE_CAPACITY};

use crate::common::Result;

pub trait Store {
    // Delete a key, or does nothing if it does not exist
    fn delete(&mut self, key: &[u8]) -> Result<()>;

    // Gets value for a key, if exist
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    // Sets value for a key, replacing existing value if exist
    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()>;
}
