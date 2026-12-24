package env

// Plant names a bug put in the core on purpose, so the simulator can show
// that its checks catch it. The code of each is behind Planted, which is
// constantly false, and compiled away, unless the build is tagged planted.
type Plant string

const (
	// PlantAckOnTimeout acknowledges a commit whose create got no answer.
	PlantAckOnTimeout Plant = "ack-on-timeout"
	// PlantRecommitsOnTimeout takes such a commit for failed and commits its
	// batch again at the next generation, whoever filled the first.
	PlantRecommitsOnTimeout Plant = "recommits-on-timeout"
	// PlantReusesOffsets commits a batch that lost its slot at the offsets it
	// had there, once the writer has the group again.
	PlantReusesOffsets Plant = "reuses-offsets"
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
	// PlantWritesBeforeEpoch commits what waits for a takeover ahead of the
	// epoch change, at the epoch that would begin.
	PlantWritesBeforeEpoch Plant = "writes-before-epoch"
	// PlantEpochFromMemory takes over at the epoch after the last one this
	// writer had, not after the chain's.
	PlantEpochFromMemory Plant = "epoch-from-memory"
	// PlantTrimsPastEnd trims to where it was asked to, past the end or not.
	PlantTrimsPastEnd Plant = "trims-past-end"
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
	// PlantReadsFromListing answers a fetch at the head with the newest
	// segment in seg/, committed or not.
	PlantReadsFromListing Plant = "reads-from-listing"
	// PlantSkipsHeadProbe answers a fresh fetch from a cached head.
	PlantSkipsHeadProbe Plant = "skips-head-probe"
	// PlantTrustsMissing takes a record that is missing for the end of the
	// chain, although it may have been pruned.
	PlantTrustsMissing Plant = "trusts-missing"
	// PlantTrustsSlot serves once its epoch change has a slot, although the
	// record there before may have been pruned.
	PlantTrustsSlot Plant = "trusts-slot"
	// PlantCollectsForOne collects a segment by the first slot it lists,
	// although other groups may share it.
	PlantCollectsForOne Plant = "collects-for-one"
	// PlantPrunesTakeovers prunes epoch changes like any other record.
	PlantPrunesTakeovers Plant = "prunes-takeovers"
	// PlantPrunesInline prunes a record although it holds live data inline.
	PlantPrunesInline Plant = "prunes-inline"
)
