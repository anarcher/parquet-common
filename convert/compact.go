// Copyright The Prometheus Authors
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

package convert

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/prometheus-community/parquet-common/schema"
	pstorage "github.com/prometheus-community/parquet-common/storage"
)

// CompactInput represents a single parquet shard to be compacted.
type CompactInput struct {
	Name     string // Name/path of the parquet block
	ShardIdx int    // Shard index within the block
}

// CompactOption configures the compaction process.
type CompactOption func(*compactOpts)

type compactOpts struct {
	convertOpts
	mint, maxt int64
}

// WithCompactName sets the output name for the compacted shard.
func WithCompactName(name string) CompactOption {
	return func(o *compactOpts) {
		o.name = name
	}
}

// WithCompactRowGroupSize sets the row group size for the output file.
func WithCompactRowGroupSize(size int) CompactOption {
	return func(o *compactOpts) {
		o.rowGroupSize = size
	}
}

// WithCompactColDuration sets the column duration for the output file.
func WithCompactColDuration(d time.Duration) CompactOption {
	return func(o *compactOpts) {
		o.colDuration = d
	}
}

// WithCompactTimeRange sets the time range for the compacted output.
func WithCompactTimeRange(mint, maxt int64) CompactOption {
	return func(o *compactOpts) {
		o.mint = mint
		o.maxt = maxt
	}
}

// WithCompactSortBy sets the labels to sort by in the output.
func WithCompactSortBy(lbls ...string) CompactOption {
	return func(o *compactOpts) {
		o.sortedLabels = lbls
	}
}

// WithCompactBloomFilterLabels sets which labels to create bloom filters for.
func WithCompactBloomFilterLabels(lbls ...string) CompactOption {
	return func(o *compactOpts) {
		o.bloomfilterLabels = lbls
	}
}

// CompactShards reads multiple parquet shards and compacts them into a single shard.
// This is useful for combining small time-interval files (e.g., 1-minute files)
// into larger ones (e.g., 1-hour files).
//
// Parameters:
//   - ctx: Context for cancellation
//   - opener: Parquet file opener (bucket or local)
//   - inputs: List of shards to compact
//   - writer: Output writer for the compacted files
//   - logger: Logger for progress reporting
//   - opts: Compaction options
//
// Returns the number of series written and any error encountered.
func CompactShards(
	ctx context.Context,
	opener pstorage.ParquetOpener,
	inputs []CompactInput,
	writer PipeReaderWriter,
	logger *slog.Logger,
	opts ...CompactOption,
) (int64, error) {
	if len(inputs) == 0 {
		return 0, fmt.Errorf("no inputs provided for compaction")
	}

	cfg := compactOpts{
		convertOpts: DefaultConvertOpts,
		mint:        math.MinInt64,
		maxt:        math.MaxInt64,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	logger.Info("starting compaction", "inputs", len(inputs), "output", cfg.name)

	// Collect all label names and time ranges from input shards
	var allLabelNames []string
	labelNamesSet := make(map[string]struct{})
	var globalMint, globalMaxt int64 = math.MaxInt64, math.MinInt64

	// Open all input shards and collect metadata
	seriesSets := make([]storage.ChunkSeriesSet, 0, len(inputs))
	closers := make([]io.Closer, 0, len(inputs))

	defer func() {
		for _, closer := range closers {
			_ = closer.Close()
		}
	}()

	for _, input := range inputs {
		shard, err := pstorage.NewParquetShardOpener(ctx, input.Name, opener, opener, input.ShardIdx)
		if err != nil {
			return 0, fmt.Errorf("failed to open shard %s/%d: %w", input.Name, input.ShardIdx, err)
		}
		closers = append(closers, shard)

		tsdbSchema, err := shard.TSDBSchema()
		if err != nil {
			return 0, fmt.Errorf("failed to get schema for %s/%d: %w", input.Name, input.ShardIdx, err)
		}

		// Collect label names from this shard
		for _, col := range shard.LabelsFile().Schema().Columns() {
			labelName, ok := schema.ExtractLabelFromColumn(col[0])
			if !ok {
				continue
			}
			if _, exists := labelNamesSet[labelName]; !exists {
				labelNamesSet[labelName] = struct{}{}
				allLabelNames = append(allLabelNames, labelName)
			}
		}

		// Update global time range
		if tsdbSchema.MinTs < globalMint {
			globalMint = tsdbSchema.MinTs
		}
		if tsdbSchema.MaxTs > globalMaxt {
			globalMaxt = tsdbSchema.MaxTs
		}

		// Create series set for this shard
		seriesSet, err := NewParquetChunkSeriesSet(ctx, shard, cfg.mint, cfg.maxt)
		if err != nil {
			return 0, fmt.Errorf("failed to create series set for %s/%d: %w", input.Name, input.ShardIdx, err)
		}
		closers = append(closers, seriesSet)
		seriesSets = append(seriesSets, seriesSet)
	}

	// Use provided time range or inferred from inputs
	if cfg.mint == math.MinInt64 {
		cfg.mint = globalMint
	}
	if cfg.maxt == math.MaxInt64 {
		cfg.maxt = globalMaxt
	}

	logger.Info("collected metadata",
		"label_names", len(allLabelNames),
		"mint", cfg.mint,
		"maxt", cfg.maxt,
	)

	// Build schema for output
	schemaBuilder := schema.NewBuilder(cfg.mint, cfg.maxt, cfg.colDuration.Milliseconds())
	schemaBuilder.AddLabelNameColumn(allLabelNames...)
	tsdbSchema, err := schemaBuilder.Build()
	if err != nil {
		return 0, fmt.Errorf("failed to build schema: %w", err)
	}

	// Merge all series sets
	mergedSet := NewMergeChunkSeriesSet(
		seriesSets,
		labels.Compare,
		storage.NewConcatenatingChunkSeriesMerger(),
	)

	// Create row reader from merged series set
	rowReader := newTSDBRowReader(ctx, nil, mergedSet, tsdbSchema, cfg.convertOpts)

	// Create output projections
	labelsProjection, err := tsdbSchema.LabelsProjection(cfg.labelsCompressionOpts...)
	if err != nil {
		return 0, fmt.Errorf("failed to create labels projection: %w", err)
	}
	chunksProjection, err := tsdbSchema.ChunksProjection(cfg.chunksCompressionOpts...)
	if err != nil {
		return 0, fmt.Errorf("failed to create chunks projection: %w", err)
	}

	outSchemas := outSchemasForShard(cfg.name, 0, []*schema.TSDBProjection{labelsProjection, chunksProjection})

	// Write the compacted output
	n, err := writeFile(ctx, tsdbSchema, outSchemas, rowReader, writer, &cfg.convertOpts)
	if err != nil {
		return 0, fmt.Errorf("failed to write compacted file: %w", err)
	}

	logger.Info("compaction completed", "series_written", n, "output", cfg.name)

	return n, nil
}

// CompactShardsFromBucket compacts multiple shards from a bucket storage.
func CompactShardsFromBucket(
	ctx context.Context,
	opener pstorage.ParquetOpener,
	inputs []CompactInput,
	outputWriter PipeReaderWriter,
	logger *slog.Logger,
	opts ...CompactOption,
) (int64, error) {
	return CompactShards(ctx, opener, inputs, outputWriter, logger, opts...)
}

// CompactShardsToLocal compacts multiple shards and writes output to local filesystem.
func CompactShardsToLocal(
	ctx context.Context,
	opener pstorage.ParquetOpener,
	inputs []CompactInput,
	outputDir string,
	logger *slog.Logger,
	opts ...CompactOption,
) (int64, error) {
	writer := NewPipeReaderFileWriter(outputDir)
	return CompactShards(ctx, opener, inputs, writer, logger, opts...)
}
