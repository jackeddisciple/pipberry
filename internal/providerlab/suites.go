package providerlab

// Suites is the catalog, in order.
func Suites() []Suite {
	return []Suite{createRace, createUnderQuorumLoss, createExisting, ifMatchRace, readAfterCreate, missingThenCreated, listAfterCreate, lostResponse, delayedApply, multipartRace, deleteRace, throttling, checksums, etags, latency, endToEnd}
}
