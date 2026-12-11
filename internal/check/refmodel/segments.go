package refmodel

import "github.com/jackeddisciple/pipberry/internal/format"

// SegmentInfoOf extracts the intents and footer index of a decoded segment.
func SegmentInfoOf(seg *format.Segment) SegmentInfo {
	info := SegmentInfo{
		Intents: make([]Slot, len(seg.Header.Intents)),
		Blocks:  make([]BlockLocation, len(seg.Index)),
	}
	for i, in := range seg.Header.Intents {
		info.Intents[i] = Slot{CG: in.CG, Gen: in.Gen}
	}
	for i, e := range seg.Index {
		info.Blocks[i] = BlockLocation{Offset: e.Offset, Length: e.Length, SHA256: e.SHA256}
	}
	return info
}
