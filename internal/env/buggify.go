package env

// Buggify sites. The core asks Env.Buggify at each, to push itself into a
// rare path; production never says yes, and the simulator says yes at a
// per-seed rate on the sites it enabled for the run.
const (
	// SiteTinyBatches seals a batch after one request, multiplying commit races.
	SiteTinyBatches = "writer.tiny_batches"
	// SiteDelayCommit waits between a segment upload and its commit create,
	// widening the ambiguity window.
	SiteDelayCommit = "writer.delay_commit"
	// SiteSlowTakeover waits between the read that decided a takeover and its
	// create, while the group goes on without this agent.
	SiteSlowTakeover = "writer.slow_takeover"
	// SiteHintFail fails a hint update without sending it.
	SiteHintFail = "hint.fail"
	// SiteCkptNow writes a checkpoint at once, even mid-takeover.
	SiteCkptNow = "ckpt.now"
	// SiteIdleProbe probes the slot past the head now, racing takeovers.
	SiteIdleProbe = "owner.idle_probe"
	// SiteReaderRest has a reader forget the log right before it is asked.
	SiteReaderRest = "reader.rest"
	// SiteSmallMailbox shrinks a group's request buffer to force backpressure.
	SiteSmallMailbox = "runtime.small_mailbox"
	// SiteGCEager runs GC at once with the least grace simulation allows.
	SiteGCEager = "gc.eager"
)

// SmallMailbox is the request buffer a group gets when SiteSmallMailbox fires.
const SmallMailbox = 4 << 10

// Sites lists every buggify site, sorted.
func Sites() []string {
	return []string{SiteCkptNow, SiteGCEager, SiteHintFail, SiteIdleProbe, SiteReaderRest, SiteSmallMailbox, SiteDelayCommit, SiteSlowTakeover, SiteTinyBatches}
}
