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

package compact

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/prometheus-community/parquet-common/convert"
	"github.com/prometheus-community/parquet-common/schema"
	pstorage "github.com/prometheus-community/parquet-common/storage"
)

// Input represents a single parquet shard to be compacted.
type Input struct {
	Name     string // Name/path of the parquet block
	ShardIdx int    // Shard index within the block
}

// Option configures the compaction process.
type Option func(*opts)

type opts struct {
	name              string
	rowGroupSize      int
	colDuration       time.Duration
	mint, maxt        int64
	sortedLabels      []string
	bloomfilterLabels []string
}

var defaultOpts = opts{
	name:              "compacted",
	rowGroupSize:      1e6,
	colDuration:       time.Hour * 8,
	mint:              math.MinInt64,
	maxt:              math.MaxInt64,
	sortedLabels:      []string{labels.MetricName},
	bloomfilterLabels: []string{labels.MetricName},
}

// WithName sets the output name for the compacted shard.
func WithName(name string) Option {
	return func(o *opts) {
		o.name = name
	}
}

// WithRowGroupSize sets the row group size for the output file.
func WithRowGroupSize(size int) Option {
	return func(o *opts) {
		o.rowGroupSize = size
	}
}

// WithColDuration sets the column duration for the output file.
func WithColDuration(d time.Duration) Option {
	return func(o *opts) {
		o.colDuration = d
	}
}

// WithTimeRange sets the time range for the compacted output.
func WithTimeRange(mint, maxt int64) Option {
	return func(o *opts) {
		o.mint = mint
		o.maxt = maxt
	}
}

// WithSortBy sets the labels to sort by in the output.
func WithSortBy(lbls ...string) Option {
	return func(o *opts) {
		o.sortedLabels = lbls
	}
}

// WithBloomFilterLabels sets which labels to create bloom filters for.
func WithBloomFilterLabels(lbls ...string) Option {
	return func(o *opts) {
		o.bloomfilterLabels = lbls
	}
}

// Shards reads multiple parquet shards and compacts them into a single shard.
// This is useful for combining small time-interval files (e.g., 1-minute files)
// into larger ones (e.g., 1-hour files).
//
// Parameters:
//   - ctx: Context for cancellation
//   - opener: Parquet file opener (bucket or local)
//   - inputs: List of shards to compact
//   - writer: Output writer for the compacted files
//   - logger: Logger for progress reporting
//   - options: Compaction options
//
// Returns the number of series written and any error encountered.
func Shards(
	ctx context.Context,
	opener pstorage.ParquetOpener,
	inputs []Input,
	writer convert.PipeReaderWriter,
	logger *slog.Logger,
	options ...Option,
) (int64, error) {
	if len(inputs) == 0 {
		return 0, fmt.Errorf("no inputs provided for compaction")
	}

	cfg := defaultOpts
	for _, opt := range options {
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
	mergedSet := convert.NewMergeChunkSeriesSet(
		seriesSets,
		labels.Compare,
		storage.NewConcatenatingChunkSeriesMerger(),
	)

	// Create row reader from merged series set
	rowReader := convert.NewTSDBRowReaderFromSeriesSet(ctx, mergedSet, tsdbSchema)

	// Create the writer
	preShardedWriter, err := convert.NewPreShardedWriter(
		0, // shard index
		rowReader,
		tsdbSchema,
		writer,
		logger,
		convert.WithName(cfg.name),
		convert.WithRowGroupSize(cfg.rowGroupSize),
		convert.WithSortBy(cfg.sortedLabels...),
		convert.WithBloomFilterLabels(cfg.bloomfilterLabels...),
	)
	if err != nil {
		return 0, fmt.Errorf("failed to create writer: %w", err)
	}

	if err := preShardedWriter.Write(ctx); err != nil {
		return 0, fmt.Errorf("failed to write compacted file: %w", err)
	}

	logger.Info("compaction completed", "output", cfg.name)

	return 0, nil // TODO: return actual count
}

// ShardsToLocal compacts multiple shards and writes output to local filesystem.
func ShardsToLocal(
	ctx context.Context,
	opener pstorage.ParquetOpener,
	inputs []Input,
	outputDir string,
	logger *slog.Logger,
	options ...Option,
) (int64, error) {
	writer := convert.NewPipeReaderFileWriter(outputDir)
	return Shards(ctx, opener, inputs, writer, logger, options...)
}
