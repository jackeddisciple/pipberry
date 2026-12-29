package server

import (
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Configured is an agent as a config file describes it. Who it is, its store and
// where others find it are left to the caller.
func Configured(cfg config.Config) AgentConfig {
	var stride format.Stride
	if cfg.GC.PruneChain {
		stride = format.DefaultPruneStride
	}
	return AgentConfig{
		Cluster: cfg.Cluster,
		Writer: writer.Config{
			MaxBatchBytes: int(cfg.Write.MaxBatchBytes), MaxBatchDelay: cfg.Write.MaxBatchDelay.D(), InlineBytes: int(cfg.Write.InlineThreshold), Shared: cfg.Write.SharedSegments,
			CommitDeadline: cfg.Storage.CommitDeadline.D(),
			IdleProbe:      DefaultIdleProbe, MinDwell: cfg.Liveness.MinDwell.D(),
			CheckpointEvery: uint64(cfg.Checkpoint.EveryGenerations), CheckpointBlocks: DefaultCheckpointBlocks, CheckpointInterval: cfg.Checkpoint.MaxInterval.D(),
			HintEvery: DefaultHintEvery, HintInterval: DefaultHintInterval,
		},
		Reader:        reader.Config{RefreshInterval: cfg.Read.HeadRefresh.D()},
		Catalog:       topics.Config{Deadline: cfg.Storage.CommitDeadline.D(), PruneStride: stride},
		MaxGroupBytes: int64(cfg.Write.GroupBuffer), MaxAgentBytes: int64(cfg.Write.AgentBuffer),
		RetentionInterval: cfg.Retention.CheckInterval.D(),
	}
}
