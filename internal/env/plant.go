package env

// Plant names a bug put in the core on purpose, so the simulator can show
// that its checks catch it. The code of each is behind Planted, which is
// constantly false, and compiled away, unless the build is tagged planted.
type Plant string

const (
	// PlantAckOnTimeout acknowledges a commit whose create got no answer.
	PlantAckOnTimeout Plant = "ack-on-timeout"
	// PlantOffsetsAtSeal assigns offsets when a batch is sealed, not from
	// the head its commit builds on.
	PlantOffsetsAtSeal Plant = "offsets-at-seal"
	// PlantLinkAtSeal links a commit to the head at sealing.
	PlantLinkAtSeal Plant = "link-at-seal"
	// PlantSkipsDedup commits a batch the producer table says is committed.
	PlantSkipsDedup Plant = "skips-dedup"
	// PlantIgnoresFence retries a commit past the epoch change that took
	// its slot, still at the old epoch.
	PlantIgnoresFence Plant = "ignores-fence"
	// PlantCommitBeforeUpload sends a commit without waiting for its segment.
	PlantCommitBeforeUpload Plant = "commit-before-upload"
	// PlantServesUnclaimed serves at an epoch another agent created.
	PlantServesUnclaimed Plant = "serves-unclaimed"
	// PlantRecoverySkipsProducers restores a checkpoint without its
	// producer table.
	PlantRecoverySkipsProducers Plant = "recovery-skips-producers"
	// PlantCheckpointSkipsProducers writes one without it.
	PlantCheckpointSkipsProducers Plant = "checkpoint-skips-producers"
	// PlantForgetsRetry never looks at an unanswered commit again.
	PlantForgetsRetry Plant = "forgets-retry"
	// PlantCacheByOffset caches blocks by their offset in the segment only.
	PlantCacheByOffset Plant = "cache-by-offset"
	// PlantPartialFetch answers a fetch with the blocks that have arrived.
	PlantPartialFetch Plant = "partial-fetch"
	// PlantSkipsHeadProbe answers a fresh fetch from a cached head.
	PlantSkipsHeadProbe Plant = "skips-head-probe"
)
