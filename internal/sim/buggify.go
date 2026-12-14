package sim

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
)

// Buggify is a run's buggify plan: each site on it fires at its own rate,
// until the world goes quiet.
type Buggify map[string]Prob

// DrawBuggify turns on a random subset of the sites at random rates, as
// swarm testing does. hint.fail fails every update when on.
func DrawBuggify(s *Stream) Buggify {
	b := Buggify{}
	for _, site := range env.Sites() {
		on := s.Hit(Percent(50))
		rate := Prob(s.Between(time.Duration(Percent(1)), time.Duration(Percent(25))))
		switch {
		case !on:
		case site == env.SiteHintFail:
			b[site] = Certain
		default:
			b[site] = rate
		}
	}
	return b
}

func (w *World) buggify(node, site string) bool {
	p := w.cfg.Buggify[site]
	if p == 0 || w.quiet {
		return false
	}
	if !w.e.Stream("buggify/"+node).Decide("buggify."+site, p) {
		return false
	}
	w.fired[site]++
	w.tr.Line(node, "buggify").S("site", site).End()
	return true
}
