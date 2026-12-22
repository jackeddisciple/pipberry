//go:build planted

package zoo

import "testing"

// Every bug in the zoo is found and its counterexample shrinks. make zoo
// measures how fast.
func TestPlantedZooIsCaughtAndMinimized(t *testing.T) {
	for i, p := range Bugs() {
		t.Run(p.Zoo+"/"+p.Name, func(t *testing.T) {
			t.Parallel()
			rep := run(t, Options{Bugs: Bugs()[i : i+1], Trials: 3, Limit: 1000, From: 1, Parallel: 2})
			if r := rep.Results[0]; !r.OK || r.After.Events*10 > r.Before.Events {
				t.Fatalf("%+v", r)
			}
		})
	}
}
