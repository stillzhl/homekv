pub mod btree_store;
pub mod mvcc;
pub mod ordered_index;
pub mod shard_engine;
pub mod shard_store;
pub mod sst_kvs;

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
pub use sst_kvs::{
    blob_segment_file_name, inspect_sst_kvs_dir_read_only, parse_blob_segment_file_name,
    parse_sst_table_file_name, read_manifest_file, sst_table_file_name, BlobPtr, BlobSegmentMeta,
    KvWriteOp, SstEntry, SstEntryValue, SstKvsError, SstKvsInspectReport, SstKvsVerifyStatus,
    SstManifest, SstMeta, TieredEntry, TieredEntryPayload, TieredKvEngine, TieredSstKvs,
    TieredSstKvsConfig, TieredSstStatsSnapshot, BLOB_DIR_NAME, BLOB_MAGIC,
    DEFAULT_KV_SEP_THRESHOLD_BYTES, DEFAULT_L0_COMPACTION_TRIGGER, MANIFEST_FILE_NAME,
    MANIFEST_MAGIC, MAX_BLOB_BODY_BYTES, SST_DIR_NAME, SST_FOOTER_LEN, SST_MAGIC,
};

use crate::common::Result;

pub trait Store {
    // Delete a key, or does nothing if it does not exist
    fn delete(&mut self, key: &[u8]) -> Result<()>;

    // Gets value for a key, if exist
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    // Sets value for a key, replacing existing value if exist
    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()>;
}
