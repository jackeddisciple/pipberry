//go:build planted

package env

// PlantsBuilt reports whether this build holds the planted bugs.
const PlantsBuilt = true

// Planted reports whether e's run turned p on. Only a simulated Env can.
func Planted(e Env, p Plant) bool {
	r, ok := e.(interface{ Planted(Plant) bool })
	return ok && r.Planted(p)
}
