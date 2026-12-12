package refmodel

import "time"

func Stamp() int64 { return time.Now().UnixMilli() } // want `time.Now depends`
