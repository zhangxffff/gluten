---
layout: page
title: Gluten with Bolt Backend
nav_order: 10
parent: Getting-Started
---

# How to Build Bolt
## Independent Compilation of Bolt
Please refer to [Bolt Getting Started](https://github.com/bytedance/bolt/blob/main/README.md#getting-started)

## Compilation of Bolt as Gluten's Backend
Please refer to [Bolt Backend](../../../../README.md#bolt-backend)

## Cell shuffle

Cell shuffle is enabled by default for local shuffle and Celeborn. All settings
below use the prefix `spark.gluten.sql.columnar.shuffle.`.

| Setting | Default | Description |
| --- | --- | --- |
| `preferCellShuffle` | `true` | Select Cell whenever Bolt would use V1 or V2, including explicitly forced V1/V2. |
| `cell.enableStringDictionary` | `true` | Allow dictionary encoding for string columns. |
| `cell.stringDictionaryProbeRowCount` | `64` | Minimum first-batch row count for dictionary probing, in `[0, 4294967295]`. A smaller first batch disables dictionary encoding. `0` skips the probe and allows dictionary encoding for eligible columns, including all-null columns. Requires `cell.enableStringDictionary`. |
| `cell.enableNonTemporalStores` | `true` | Allow non-temporal stores on supported write paths. |
| `cell.streamCompression` | `true` | Use streaming compression where the codec supports it. |
| `cell.nativeNestedTypes` | `true` | Encode nested types natively. Set to `false` to use the nested type adapter. |
| `cell.adaptiveCompression` | `true` | Adapt compression to how well each stream compresses. |
| `cell.spillMemoryBytes` | `-1` | Maximum local spill data held in memory, in bytes (e.g. `256m`). `-1` allows uncapped growth until memory pressure. `0` writes all spill data to disk. |
| `cell.cellMemorySpillRatio` | `0.0` | Trigger local spill when Cell chunks and buffered spill data exceed this fraction of the smaller effective pool/task limit. Range `[0.0, 2.0]`. A zero ratio or an absent limit disables the trigger. Celeborn requests a window push at the next batch boundary. |
| `cell.cellSpillBytesPerStream` | `512k` | Positive byte count. Local shuffle starts proactive spilling at a batch boundary when Cell data exceeds `max(64 MiB, partitions × streams × setting)`. It spills the largest partitions first until half the threshold remains. |
| `aqeTargetCompressionRatio` | `3.0` | Target shuffle compression ratio assumed by Spark AQE when sizing post-shuffle partitions. When a Bolt shuffle stage achieves a higher effective compression ratio (`dataSize / compressedBytes`), AQE `MapOutputStatistics` partition sizes are scaled up without modifying physical `MapStatus`. Set to `0` to disable. |
| `aqeMaxScaleFactor` | `4.0` | Upper bound (`>= 1.0`) on the AQE `MapOutputStatistics` scale factor applied when effective shuffle compression ratio exceeds `aqeTargetCompressionRatio`. |

Set `forceShuffleWriterType=4` to use Cell for every partitioning. Adaptive
row-based selection and forced row-based writer type `3` apply to hash and
range exchanges. Single-partition and round-robin exchanges use V1 when Cell
is disabled. Uniffle ignores the Cell preference and rejects forced type `4`.

Each shuffle dependency captures these options so Spark readers use the same
format as their writer, even after the SQL configuration changes.
