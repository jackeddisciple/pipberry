package liveness

// Winner is the agent that should own cg: the one with the highest score
// for it, whatever order agents come in. It is empty if there are none.
func Winner(cg string, agents []string) string {
	best, top := "", uint64(0)
	for _, a := range agents {
		if s := score(cg, a); best == "" || s > top || s == top && a < best {
			best, top = a, s
		}
	}
	return best
}

// rank is how many of agents come before agent in line for cg.
func rank(cg, agent string, agents []string) int {
	n, own := 0, score(cg, agent)
	for _, a := range agents {
		if s := score(cg, a); s > own || s == own && a < agent {
			n++
		}
	}
	return n
}

// score is FNV-1a over both names, then a finalizer: FNV alone spreads the
// last bytes of similar agent names too little to share groups evenly.
func score(cg, agent string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(cg) {
		h = (h ^ uint64(cg[i])) * 1099511628211
	}
	h = (h ^ 0xff) * 1099511628211
	for i := range len(agent) {
		h = (h ^ uint64(agent[i])) * 1099511628211
	}
	h = (h ^ h>>30) * 0xbf58476d1ce4e5b9
	h = (h ^ h>>27) * 0x94d049bb133111eb
	return h ^ h>>31
}
