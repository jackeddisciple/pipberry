package inspect

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

var marks = map[Class]string{
	Violation: "✗", Epoch: "◆", Commit: "■", Write: "□", Ack: "✓", Fetch: "○", Fault: "!", Node: "▲",
}

type legendEntry struct {
	class Class
	name  string
}

// legend names the classes with a mark. The last stands for all others.
var legend = []legendEntry{
	{Violation, "violation"}, {Epoch, "new epoch"}, {Commit, "commit"}, {Write, "write"}, {Ack, "ack"}, {Fetch, "read"}, {Fault, "fault"}, {Node, "node"}, {Step, "other"},
}

func markOf(c Class) string {
	if m, ok := marks[c]; ok {
		return m
	}
	return "●"
}

// Rounded before it is a fraction, as the page does it too.
func seconds(d time.Duration) string { return fmt.Sprintf("%.6f", d.Round(time.Microsecond).Seconds()) }

// Text draws the timeline for a terminal: a column per lane, and each entry
// marked on its own.
func (t *Timeline) Text(out io.Writer) error {
	w := bufio.NewWriter(out)
	for _, f := range t.Facts {
		fmt.Fprintf(w, "%-11s %s\n", f.Name, f.Text)
	}
	fmt.Fprintf(w, "%-11s %d of %d trace lines\n", "shown", len(t.Entries), t.Lines)
	var names []string
	for _, l := range legend {
		names = append(names, markOf(l.class)+" "+l.name)
	}
	fmt.Fprintf(w, "%-11s %s\n\n", "marks", strings.Join(names, "  "))
	wide := 0
	for i, l := range t.Lanes {
		fmt.Fprintf(w, "%12s %s%s\n", "", strings.Repeat("│ ", i), l)
		wide = max(wide, len(l))
	}
	for i := range t.Entries {
		e := &t.Entries[i]
		at := slices.Index(t.Lanes, e.Lane)
		fmt.Fprintf(w, "%12s %s%s %s %-*s  %s\n", seconds(e.At), strings.Repeat("│ ", at), markOf(e.Class), strings.Repeat("│ ", len(t.Lanes)-at-1), wide, e.Lane, e.Text)
	}
	return w.Flush()
}
