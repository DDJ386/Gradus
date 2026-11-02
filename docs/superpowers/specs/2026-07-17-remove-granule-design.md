# Remove Granule Design

## Goal

Remove the granule concept and all compatibility surfaces from the active source tree. After the change, partition is the
only workload placement unit exposed by benchmark generation and transaction APIs. Mixed-version binaries and old
serialized transactions are explicitly unsupported.

## Current State

The current tree contains more than 600 case-insensitive granule references across 38 files. They fall into five groups:

1. `core/Context.{h,cpp}` exposes `granules_per_partition` through the `--granule_count` flag, and benchmark entry points
   log or derive values from it.
2. YCSB divides each partition into `keysPerGranule` ranges. Its query generator forces the first key into a caller-selected
   granule, records per-partition granule sets, and maps keys through three-argument `getGlobalKeyID`.
3. TPCC, SmallBank, and TATP retain granule arguments, query arrays, accessors, transaction members, and serialization
   fields even where the values no longer affect execution.
4. Transaction base classes in Gradus and its variants, Silo, Sundial, and TwoPLPasha expose granule accessors and accept a
   trailing granule ID in point and scan APIs. Benchmark transaction implementations satisfy and call those interfaces.
5. `common/MessagePiece.h` and `protocol/TwoPLPasha/TwoPLPashaRWKey.h` reserve granule bit fields. Their granule getters have
   no consumers, so the fields carry no active protocol state.

## Chosen Approach

Use a dependency-ordered removal that keeps the repository buildable between stages:

1. Replace benchmark generation and transaction serialization with partition-only data models.
2. Remove granule parameters and virtual methods from protocol transaction APIs and migrate all callers.
3. Remove global configuration, benchmark-specific mapping helpers, and unused wire/key bit fields.
4. Update tests and perform a repository-wide residue check plus distributed validation.

This is preferred over a single mechanical rewrite because template signature failures and behavioral key-generation
regressions can be isolated to one stage. A compatibility shim is intentionally excluded because all nodes will be upgraded
together and old serialized data need not be accepted.

## Target Design

### Workload Placement

`partition_id` is the only placement input passed from executors to workloads. Every workload's `next_transaction` method
and transaction constructor drops `granule_id`. Transaction serialization and deserialization encode the partition and
other existing transaction metadata, but no granule field. The new format is deliberately incompatible with the old one.

Query types retain only information used by execution: accessed keys, update flags, participating partitions, and workload-
specific scan metadata. Granule arrays, counts, and accessors are removed from YCSB, TPCC, SmallBank, and TATP queries.
Their transaction classes no longer implement `get_partition_granule_count` or `get_granule`.

### YCSB Keys

YCSB exposes one key mapping operation:

```cpp
std::size_t getGlobalKeyID(std::size_t partition_local_key, std::size_t partition_id) const;
```

`partition_local_key` spans `[0, keysPerPartition)`. RANGE placement maps it to
`partition_id * keysPerPartition + partition_local_key`; ROUND_ROBIN maps it to
`partition_local_key * partition_num + partition_id`. `getPartitionID` remains the inverse for both strategies.

Uniform generation samples the complete partition-local range. Zipf generation also yields a partition-local key in that
range before applying the same mapping. The first key follows the same distribution as subsequent keys instead of being
forced into a coordinating subrange. Existing duplicate-key retry and cross-partition selection behavior is preserved.
`keysPerGranule`, `getGranule`, the three-argument `getGlobalKeyID`, and all granule-set bookkeeping are deleted.

### Transaction APIs

Point and scan operations accept table ID, partition ID, keys/values, and operation-specific arguments only. The trailing
`granule_id` parameter is removed from overloads of `search_for_read`, `search_for_update`, `update`, `scan_for_read`,
`scan_for_update`, `scan_for_insert`, `scan_for_delete`, `insert_row`, and `delete_row` wherever it exists.

All protocol transaction base classes also drop the virtual `get_partition_granule_count` and `get_granule` contract. This
change is applied consistently to Gradus and every maintained Gradus variant, Silo, Sundial, and TwoPLPasha so benchmark
transaction templates have one protocol-independent surface.

### Configuration And Bit Layouts

Delete `--granule_count`, `Context::granules_per_partition`, benchmark logs derived from them, TPCC granule mapping helpers,
and `ALL_GRANULES`. Existing scripts that pass `--granule_count` must remove the argument rather than rely on a deprecated
alias.

`MessagePiece` remains a 64-bit header. Its granule accessor, constructor argument, mask, and offset are removed. The vacated
bits remain reserved and zero; this work does not expand message type, length, table ID, or partition ID fields. This avoids
coupling granule removal to an unrelated wire-layout redesign.

The unused granule accessor and bit constants in `TwoPLPashaRWKey` are removed. Its remaining flags keep their current bit
positions, avoiding an unnecessary representation change.

## Error And Compatibility Policy

There is no runtime compatibility mode. New binaries reject or misdecode old transaction payloads by design, so deployments
must upgrade all coordinators and workers together and must not replay old serialized transaction buffers. The command-line
parser no longer recognizes `--granule_count`; maintained experiment scripts must stop passing it.

The implementation must not silently clamp or translate granule values, retain ignored parameters, or keep deprecated
aliases. Such measures would preserve the concept the change is intended to remove.

## Verification

Verification proceeds from narrow to broad:

1. Add protocol-independent tests for YCSB RANGE and ROUND_ROBIN mapping inverses and query generation across the complete
   partition-local key range, including uniqueness and cross-partition behavior.
2. Update transaction test doubles after removal of granule virtual methods and run all component tests with
   `ctest --test-dir build --output-on-failure`.
3. Build all benchmark targets to instantiate transaction templates for every configured protocol/workload combination.
4. Run focused YCSB distributed smoke tests for uniform and Zipf generation, then run the required Gradus suite with
   `python3 -m scripts.run`.
5. Inspect every generated host log. Commits must become nonzero and stabilize, every host must print `Coordinator exits`,
   and no log may contain `Check failed`, `FATAL`, or `ERROR`.
6. Run a case-insensitive residue scan over maintained source, tests, scripts, configuration, and documentation changed by
   this work. `granule` and `granules` must produce no matches. Build directories, generated result artifacts, Git history,
   and unrelated historical documents are outside this criterion.

## Non-Goals

- Preserve mixed-version or old serialized transaction compatibility.
- Reassign the message-header bits freed by granule removal.
- Change partitioning algorithms, cross-partition probabilities, Zipf parameters, or protocol concurrency behavior.
- Refactor duplicated Gradus variants beyond the signature edits required for a consistent transaction API.
- Delete historical experiment results or rewrite Git history.
