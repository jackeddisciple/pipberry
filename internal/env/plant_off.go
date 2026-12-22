//go:build !planted

package env

// PlantsBuilt reports whether this build holds the planted bugs.
const PlantsBuilt = false

func Planted(Env, Plant) bool { return false }
