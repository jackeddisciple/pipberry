package corelike

import "time"

// A sibling whose name merely starts like the core is out of scope.
func Now() time.Time { return time.Now() }
