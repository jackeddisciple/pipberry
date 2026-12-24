package metrics

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Sample is one line of a scrape.
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Read takes back what a Writer wrote.
func Read(r io.Reader) ([]Sample, error) {
	var out []Sample
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		s, ok := sample(line)
		if !ok {
			return nil, fmt.Errorf("metrics: %q is not a sample", line)
		}
		out = append(out, s)
	}
	return out, sc.Err()
}

func sample(line string) (Sample, bool) {
	s := Sample{Labels: map[string]string{}}
	end := strings.IndexAny(line, "{ ")
	if end < 0 {
		return s, false
	}
	s.Name = line[:end]
	rest := line[end:]
	for rest[0] != ' ' {
		var name, value string
		var ok bool
		if name, rest, ok = strings.Cut(rest[1:], `="`); !ok {
			return s, false
		}
		if value, rest, ok = quoted(rest); !ok || rest == "" {
			return s, false
		}
		s.Labels[name] = value
		if rest[0] == '}' {
			rest = rest[1:]
			break
		}
		if rest[0] != ',' {
			return s, false
		}
	}
	if !strings.HasPrefix(rest, " ") {
		return s, false
	}
	v, err := strconv.ParseFloat(rest[1:], 64)
	s.Value = v
	return s, err == nil
}

// quoted reads up to the closing quote, and returns what follows it.
func quoted(in string) (value, rest string, ok bool) {
	var b strings.Builder
	for i := 0; i < len(in); i++ {
		switch in[i] {
		case '"':
			return b.String(), in[i+1:], true
		case '\\':
			i++
			if i == len(in) {
				return "", "", false
			}
			switch in[i] {
			case 'n':
				b.WriteByte('\n')
			case '\\', '"':
				b.WriteByte(in[i])
			default:
				return "", "", false
			}
		default:
			b.WriteByte(in[i])
		}
	}
	return "", "", false
}
