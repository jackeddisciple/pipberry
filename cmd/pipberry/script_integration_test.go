//go:build integration

package main

import "testing"

// TestIntegrationScripts runs the MinIO scripts, the restart acceptance
// check among them; make acceptance runs it alone.
func TestIntegrationScripts(t *testing.T) {
	minioBucket(t)
	scripts(t, "testdata/script-int")
}
