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
	"math"

	"github.com/parquet-go/parquet-go"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/prometheus-community/parquet-common/schema"
	pstorage "github.com/prometheus-community/parquet-common/storage"
)

// ParquetChunkSeriesSet implements storage.ChunkSeriesSet by reading from Parquet files.
// It reads series data from labels and chunks parquet files and converts them to ChunkSeries.
type ParquetChunkSeriesSet struct {
	ctx    context.Context
	shard  pstorage.ParquetShard
	schema *schema.TSDBSchema

	labelsReader *parquet.GenericReader[any]
	chunksReader *parquet.GenericReader[any]

	decoder *schema.PrometheusParquetChunksDecoder

	currentSeries *parquetChunkSeries
	err           error
	done          bool

	mint, maxt int64
}

// NewParquetChunkSeriesSet creates a new ChunkSeriesSet from a ParquetShard.
func NewParquetChunkSeriesSet(
	ctx context.Context,
	shard pstorage.ParquetShard,
	mint, maxt int64,
) (*ParquetChunkSeriesSet, error) {
	tsdbSchema, err := shard.TSDBSchema()
	if err != nil {
		return nil, fmt.Errorf("failed to get schema: %w", err)
	}

	labelsFile := shard.LabelsFile()
	chunksFile := shard.ChunksFile()

	labelsReader := parquet.NewGenericReader[any](labelsFile)
	chunksReader := parquet.NewGenericReader[any](chunksFile)

	return &ParquetChunkSeriesSet{
		ctx:          ctx,
		shard:        shard,
		schema:       tsdbSchema,
		labelsReader: labelsReader,
		chunksReader: chunksReader,
		decoder:      schema.NewPrometheusParquetChunksDecoder(chunkenc.NewPool()),
		mint:         mint,
		maxt:         maxt,
	}, nil
}

func (p *ParquetChunkSeriesSet) Next() bool {
	if p.done || p.err != nil {
		return false
	}

	labelRows := make([]parquet.Row, 1)
	chunkRows := make([]parquet.Row, 1)

	// Read one row from labels file
	n, err := p.labelsReader.ReadRows(labelRows)
	if err != nil || n == 0 {
		p.done = true
		return false
	}

	// Read corresponding row from chunks file
	n, err = p.chunksReader.ReadRows(chunkRows)
	if err != nil || n == 0 {
		p.done = true
		return false
	}

	// Parse labels from row
	lbls, err := p.parseLabels(labelRows[0])
	if err != nil {
		p.err = fmt.Errorf("failed to parse labels: %w", err)
		return false
	}

	// Parse chunks from row
	chks, err := p.parseChunks(chunkRows[0])
	if err != nil {
		p.err = fmt.Errorf("failed to parse chunks: %w", err)
		return false
	}

	p.currentSeries = &parquetChunkSeries{
		labels: lbls,
		chunks: chks,
	}

	return true
}

func (p *ParquetChunkSeriesSet) At() storage.ChunkSeries {
	return p.currentSeries
}

func (p *ParquetChunkSeriesSet) Err() error {
	return p.err
}

func (p *ParquetChunkSeriesSet) Warnings() annotations.Annotations {
	return nil
}

func (p *ParquetChunkSeriesSet) parseLabels(row parquet.Row) (labels.Labels, error) {
	lblBuilder := labels.NewScratchBuilder(len(row))

	labelsSchema := p.shard.LabelsFile().Schema()

	for _, col := range row {
		colIdx := col.Column()
		colName := labelsSchema.Columns()[colIdx][0]

		// Skip non-label columns
		labelName, ok := schema.ExtractLabelFromColumn(colName)
		if !ok {
			continue
		}

		if col.IsNull() {
			continue
		}

		lblBuilder.Add(labelName, string(col.ByteArray()))
	}

	lblBuilder.Sort()
	return lblBuilder.Labels(), nil
}

func (p *ParquetChunkSeriesSet) parseChunks(row parquet.Row) ([]chunks.Meta, error) {
	var allChunks []chunks.Meta

	chunksSchema := p.shard.ChunksFile().Schema()

	for _, col := range row {
		if col.IsNull() {
			continue
		}

		colIdx := col.Column()
		colName := chunksSchema.Columns()[colIdx][0]

		// Only process data columns
		if !schema.IsDataColumn(colName) {
			continue
		}

		data := col.ByteArray()
		if len(data) == 0 {
			continue
		}

		decoded, err := p.decoder.Decode(data, p.mint, p.maxt)
		if err != nil {
			return nil, fmt.Errorf("failed to decode chunks for column %s: %w", colName, err)
		}

		allChunks = append(allChunks, decoded...)
	}

	return allChunks, nil
}

// Close releases resources associated with the series set.
func (p *ParquetChunkSeriesSet) Close() error {
	var errs []error
	if err := p.labelsReader.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := p.chunksReader.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("failed to close readers: %v", errs)
	}
	return nil
}

// parquetChunkSeries implements storage.ChunkSeries
type parquetChunkSeries struct {
	labels labels.Labels
	chunks []chunks.Meta
}

func (s *parquetChunkSeries) Labels() labels.Labels {
	return s.labels
}

func (s *parquetChunkSeries) Iterator(it chunks.Iterator) chunks.Iterator {
	return &chunkMetaIterator{
		chunks: s.chunks,
		idx:    -1,
	}
}

// chunkMetaIterator implements chunks.Iterator
type chunkMetaIterator struct {
	chunks []chunks.Meta
	idx    int
}

func (it *chunkMetaIterator) Next() bool {
	it.idx++
	return it.idx < len(it.chunks)
}

func (it *chunkMetaIterator) At() chunks.Meta {
	return it.chunks[it.idx]
}

func (it *chunkMetaIterator) Err() error {
	return nil
}

// OpenParquetShardAsSeriesSet opens a parquet shard and returns it as a ChunkSeriesSet.
func OpenParquetShardAsSeriesSet(
	ctx context.Context,
	opener pstorage.ParquetOpener,
	name string,
	shardIdx int,
) (*ParquetChunkSeriesSet, func() error, error) {
	shard, err := pstorage.NewParquetShardOpener(ctx, name, opener, opener, shardIdx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open shard: %w", err)
	}

	seriesSet, err := NewParquetChunkSeriesSet(ctx, shard, math.MinInt64, math.MaxInt64)
	if err != nil {
		_ = shard.Close()
		return nil, nil, fmt.Errorf("failed to create series set: %w", err)
	}

	closeFunc := func() error {
		if err := seriesSet.Close(); err != nil {
			_ = shard.Close()
			return err
		}
		return shard.Close()
	}

	return seriesSet, closeFunc, nil
}
