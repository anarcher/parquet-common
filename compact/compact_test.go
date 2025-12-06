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
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/prometheus-community/parquet-common/convert"
	"github.com/prometheus-community/parquet-common/schema"
	"github.com/prometheus-community/parquet-common/storage"
)

func TestCompactShards(t *testing.T) {
	ctx := context.Background()
	logger := promslog.NewNopLogger()

	// Create temp directories for input and output
	inputDir := t.TempDir()
	outputDir := t.TempDir()

	bkt, err := filesystem.NewBucket(inputDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = bkt.Close() })

	// Create multiple small "1-minute" blocks
	numBlocks := 3
	seriesPerBlock := 100
	samplesPerSeries := 10
	step := time.Minute

	// Track all series for verification
	allSeriesHashes := make(map[uint64]struct{})

	for blockIdx := 0; blockIdx < numBlocks; blockIdx++ {
		st := teststorage.New(t)

		app := st.Appender(ctx)
		blockStartTime := int64(blockIdx) * step.Milliseconds() * int64(samplesPerSeries)

		for i := 0; i < seriesPerBlock; i++ {
			for j := 0; j < samplesPerSeries; j++ {
				lbls := labels.FromStrings(
					"__name__", "test_metric",
					"instance", fmt.Sprintf("instance_%d", i),
					"block", fmt.Sprintf("%d", blockIdx),
				)
				allSeriesHashes[lbls.Hash()] = struct{}{}
				ts := blockStartTime + int64(j)*step.Milliseconds()
				_, err := app.Append(0, lbls, ts, float64(i*samplesPerSeries+j))
				require.NoError(t, err)
			}
		}

		require.NoError(t, app.Commit())
		h := st.Head()

		blockName := fmt.Sprintf("block_%d", blockIdx)
		_, err := convert.ConvertTSDBBlock(
			ctx, bkt,
			h.MinTime(), h.MaxTime(), []convert.Convertible{h},
			logger,
			convert.WithName(blockName),
			convert.WithColDuration(time.Hour),
			convert.WithRowGroupSize(50),
		)
		require.NoError(t, err)

		require.NoError(t, st.Close())
	}

	// Create inputs for compaction
	inputs := make([]Input, numBlocks)
	for i := 0; i < numBlocks; i++ {
		inputs[i] = Input{
			Name:     fmt.Sprintf("block_%d", i),
			ShardIdx: 0,
		}
	}

	// Create opener for input files
	opener := storage.NewParquetBucketOpener(bkt)

	// Create output writer
	outputBkt, err := filesystem.NewBucket(outputDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = outputBkt.Close() })

	outputWriter := convert.NewPipeReaderBucketWriter(outputBkt)

	// Run compaction
	_, err = Shards(
		ctx,
		opener,
		inputs,
		outputWriter,
		logger,
		WithName("compacted"),
		WithRowGroupSize(100),
		WithColDuration(time.Hour),
	)
	require.NoError(t, err)

	// Verify the compacted output
	outputOpener := storage.NewParquetBucketOpener(outputBkt)
	compactedShard, err := storage.NewParquetShardOpener(
		ctx, "compacted", outputOpener, outputOpener, 0,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = compactedShard.Close() })

	// Read all series from compacted shard
	series, chunks, err := readSeries(t, compactedShard)
	require.NoError(t, err)

	// Verify counts
	require.Equal(t, numBlocks*seriesPerBlock, len(series))
	require.Equal(t, numBlocks*seriesPerBlock, len(chunks))

	// Verify all series are present
	for _, s := range series {
		require.Contains(t, allSeriesHashes, s.Hash())
	}

	// Verify chunks have data
	for i, chks := range chunks {
		require.NotEmpty(t, chks, "series %d should have chunks", i)
		totalSamples := 0
		for _, c := range chks {
			totalSamples += c.Chunk.NumSamples()
		}
		require.Equal(t, samplesPerSeries, totalSamples, "series %d should have %d samples", i, samplesPerSeries)
	}
}

func TestShardsToLocal(t *testing.T) {
	ctx := context.Background()
	logger := promslog.NewNopLogger()

	inputDir := t.TempDir()
	outputDir := t.TempDir()

	bkt, err := filesystem.NewBucket(inputDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = bkt.Close() })

	// Create a single block
	st := teststorage.New(t)
	app := st.Appender(ctx)

	seriesCount := 50
	for i := 0; i < seriesCount; i++ {
		for j := 0; j < 5; j++ {
			lbls := labels.FromStrings("__name__", "metric", "id", fmt.Sprintf("%d", i))
			_, err := app.Append(0, lbls, int64(j)*60000, float64(i))
			require.NoError(t, err)
		}
	}

	require.NoError(t, app.Commit())
	h := st.Head()

	_, err = convert.ConvertTSDBBlock(
		ctx, bkt,
		h.MinTime(), h.MaxTime(), []convert.Convertible{h},
		logger,
		convert.WithName("input_block"),
		convert.WithColDuration(time.Hour),
	)
	require.NoError(t, err)
	require.NoError(t, st.Close())

	// Compact to local
	opener := storage.NewParquetBucketOpener(bkt)
	_, err = ShardsToLocal(
		ctx,
		opener,
		[]Input{{Name: "input_block", ShardIdx: 0}},
		outputDir,
		logger,
		WithName("local_compacted"),
	)
	require.NoError(t, err)

	// Verify output files exist
	localOpener := storage.NewParquetLocalFileOpener()
	shard, err := storage.NewParquetShardOpener(
		ctx, filepath.Join(outputDir, "local_compacted"), localOpener, localOpener, 0,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = shard.Close() })

	series, _, err := readSeries(t, shard)
	require.NoError(t, err)
	require.Equal(t, seriesCount, len(series))
}

func TestShards_EmptyInput(t *testing.T) {
	ctx := context.Background()
	logger := promslog.NewNopLogger()

	outputDir := t.TempDir()
	outputBkt, err := filesystem.NewBucket(outputDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = outputBkt.Close() })

	outputWriter := convert.NewPipeReaderBucketWriter(outputBkt)

	// Try to compact with no inputs
	_, err = Shards(
		ctx,
		nil,
		[]Input{},
		outputWriter,
		logger,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no inputs provided")
}

func TestShards_MergesOverlappingSeries(t *testing.T) {
	ctx := context.Background()
	logger := promslog.NewNopLogger()

	inputDir := t.TempDir()
	outputDir := t.TempDir()

	bkt, err := filesystem.NewBucket(inputDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = bkt.Close() })

	// Create two blocks with the same series but different time ranges
	for blockIdx := 0; blockIdx < 2; blockIdx++ {
		st := teststorage.New(t)
		app := st.Appender(ctx)

		// Same series in both blocks, different timestamps
		baseTime := int64(blockIdx) * 3600000 // 1 hour apart
		for i := 0; i < 10; i++ {
			for j := 0; j < 5; j++ {
				lbls := labels.FromStrings("__name__", "overlap_metric", "id", fmt.Sprintf("%d", i))
				ts := baseTime + int64(j)*60000
				_, err := app.Append(0, lbls, ts, float64(blockIdx*100+i))
				require.NoError(t, err)
			}
		}

		require.NoError(t, app.Commit())
		h := st.Head()

		blockName := fmt.Sprintf("overlap_block_%d", blockIdx)
		_, err := convert.ConvertTSDBBlock(
			ctx, bkt,
			h.MinTime(), h.MaxTime(), []convert.Convertible{h},
			logger,
			convert.WithName(blockName),
			convert.WithColDuration(time.Hour*2),
		)
		require.NoError(t, err)
		require.NoError(t, st.Close())
	}

	// Compact
	inputs := []Input{
		{Name: "overlap_block_0", ShardIdx: 0},
		{Name: "overlap_block_1", ShardIdx: 0},
	}

	opener := storage.NewParquetBucketOpener(bkt)
	outputBkt, err := filesystem.NewBucket(outputDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = outputBkt.Close() })

	outputWriter := convert.NewPipeReaderBucketWriter(outputBkt)

	_, err = Shards(
		ctx,
		opener,
		inputs,
		outputWriter,
		logger,
		WithName("merged"),
		WithColDuration(time.Hour*2),
	)
	require.NoError(t, err)

	// Verify the merged output
	outputOpener := storage.NewParquetBucketOpener(outputBkt)
	shard, err := storage.NewParquetShardOpener(
		ctx, "merged", outputOpener, outputOpener, 0,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = shard.Close() })

	series, chunks, err := readSeries(t, shard)
	require.NoError(t, err)

	// Should have 10 unique series (same labels merged)
	require.Equal(t, 10, len(series))

	// Each series should have chunks from both blocks (10 samples total)
	for i, chks := range chunks {
		totalSamples := 0
		for _, c := range chks {
			totalSamples += c.Chunk.NumSamples()
		}
		require.Equal(t, 10, totalSamples, "series %d should have 10 samples from both blocks", i)
	}
}

// Helper functions

func readSeries(t *testing.T, shard storage.ParquetShard) ([]labels.Labels, [][]chunks.Meta, error) {
	ctx := context.Background()
	lr := parquet.NewGenericReader[any](shard.LabelsFile().WithContext(ctx))
	cr := parquet.NewGenericReader[any](shard.ChunksFile().WithContext(ctx))

	labelsBuff := make([]parquet.Row, 100)
	chunksBuff := make([]parquet.Row, 100)
	rLbls := make([]labels.Labels, 0, 100)
	rChunks := make([][]chunks.Meta, 0, 100)
	dec := schema.NewPrometheusParquetChunksDecoder(chunkenc.NewPool())
	for {
		nl, _ := lr.ReadRows(labelsBuff)
		if nl == 0 {
			break
		}

		nc, _ := cr.ReadRows(chunksBuff)

		if nc != nl {
			return nil, nil, fmt.Errorf("unexpected number of rows read: %d, expected %d", nl, nc)
		}
		s, _, err := rowToSeries(t, lr.Schema(), dec, labelsBuff[:nl])
		if err != nil {
			return nil, nil, err
		}
		_, c, err := rowToSeries(t, cr.Schema(), dec, chunksBuff[:nl])
		if err != nil {
			return nil, nil, err
		}
		rLbls = append(rLbls, s...)
		rChunks = append(rChunks, c...)
	}

	return rLbls, rChunks, nil
}

func rowToSeries(t *testing.T, s *parquet.Schema, dec *schema.PrometheusParquetChunksDecoder, rows []parquet.Row) ([]labels.Labels, [][]chunks.Meta, error) {
	cols := s.Columns()
	b := labels.NewScratchBuilder(10)
	series := make([]labels.Labels, len(rows))
	chunksMetas := make([][]chunks.Meta, len(rows))
	for i, row := range rows {
		b.Reset()
		for colIdx, colVal := range row {
			col := cols[colIdx][0]
			label, ok := schema.ExtractLabelFromColumn(col)
			if ok {
				if colVal.IsNull() {
					continue
				}
				b.Add(label, string(colVal.ByteArray()))
			}
			if schema.IsDataColumn(col) {
				if colVal.IsNull() {
					continue
				}
				chks, err := dec.Decode(colVal.ByteArray(), 0, 1e13)
				if err != nil {
					return nil, nil, err
				}
				chunksMetas[i] = append(chunksMetas[i], chks...)
			}
		}
		b.Sort()
		series[i] = b.Labels()
	}
	return series, chunksMetas, nil
}
