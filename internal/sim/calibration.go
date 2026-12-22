package sim

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"go.yaml.in/yaml/v3"
)

// Points are the quantiles a measured latency is kept at, in parts per ten
// thousand. The provider lab measures the same ones.
var Points = [...]int{0, 1000, 2500, 5000, 7500, 9000, 9500, 9900, 9990, 10000}

// Quantiles is a measured latency distribution, one value per point.
type Quantiles [len(Points)]time.Duration

// scale splits a point so that draws between two of them are fine grained.
const scale = 1000

// at interpolates the quantile p, in parts per ten million.
func (q Quantiles) at(p int64) time.Duration {
	for i := 1; i < len(Points); i++ {
		lo, hi := int64(Points[i-1])*scale, int64(Points[i])*scale
		if p <= hi {
			return q[i-1] + time.Duration(int64(q[i]-q[i-1])*(p-lo)/(hi-lo))
		}
	}
	return q[len(q)-1]
}

// MeasuredSpec is how a real store behaved: its latency in microseconds at
// each of Points, and the rate it took. It holds numbers and no name, so a
// bundle replays the same after the provider was measured again. Nothing in
// it is drawn, so it leaves the rest of a scenario's draws alone.
type MeasuredSpec struct {
	Get  Micros `yaml:"get_us,flow"`
	Put  Micros `yaml:"put_us,flow"`
	List Micros `yaml:"list_us,flow"`
	// PerMiB is transfer time for each MiB.
	PerMiB int64 `yaml:"per_mib_us"`
	// ThrottlePerS is the highest rate one prefix took before the store
	// pushed back, 0 if it never did.
	ThrottlePerS int `yaml:"throttle_per_s,omitempty"`
}

type Micros []int64

func (m Micros) quantiles() Quantiles {
	var q Quantiles
	for i, us := range m {
		q[i] = time.Duration(us) * time.Microsecond
	}
	return q
}

func (m Micros) check(what string) error {
	if len(m) != len(Points) {
		return fmt.Errorf("latency %s has %d values, and there are %d quantiles", what, len(m), len(Points))
	}
	for i, us := range m {
		if us < 0 || i > 0 && us < m[i-1] || us > time.Minute.Microseconds() {
			return fmt.Errorf("latency %s must rise from 0 to at most a minute", what)
		}
	}
	if m[len(m)-1] == 0 {
		return fmt.Errorf("latency %s is all zero", what)
	}
	return nil
}

func (l *MeasuredSpec) validate() error {
	err := errors.Join(l.Get.check("get_us"), l.Put.check("put_us"), l.List.check("list_us"))
	if l.PerMiB < 0 || l.PerMiB > time.Minute.Microseconds() {
		err = errors.Join(err, fmt.Errorf("latency per_mib_us %d must lie within 0 and a minute", l.PerMiB))
	}
	if l.ThrottlePerS < 0 {
		err = errors.Join(err, fmt.Errorf("throttle_per_s %d is negative", l.ThrottlePerS))
	}
	return err
}

func (l *MeasuredSpec) apply(c *StoreConfig) {
	c.Get, c.Put, c.List = Latency{Measured: l.Get.quantiles()}, Latency{Measured: l.Put.quantiles()}, Latency{Measured: l.List.quantiles()}
	c.PerMiB = time.Duration(l.PerMiB) * time.Microsecond
	if c.Faults.ThrottleRate == 0 {
		c.Faults.ThrottleRate = l.ThrottlePerS
	}
}

// Calibration is what the provider lab measured of one provider.
type Calibration struct {
	Provider      string       `yaml:"provider"`
	SuiteRevision string       `yaml:"suite_revision"`
	Date          string       `yaml:"date"`
	Samples       int          `yaml:"samples"`
	Store         MeasuredSpec `yaml:"store"`
}

func ParseCalibration(raw []byte) (*Calibration, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var c Calibration
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("calibration: %w", err)
	}
	if err := c.Store.validate(); err != nil {
		return nil, fmt.Errorf("calibration of %s: %w", c.Provider, err)
	}
	return &c, nil
}

// Calibrated is the scenario on a store like the measured one. The numbers
// become part of its source. A strict scenario allows no throttling.
func (sc Scenario) Calibrated(c *Calibration) (Scenario, error) {
	if sc.Spec == nil {
		return Scenario{}, fmt.Errorf("%s has no source to calibrate", sc.ID)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(sc.Source, &doc); err != nil {
		return Scenario{}, err
	}
	root := doc.Content[0]
	st := child(root, "store")
	if st == nil {
		st = &yaml.Node{Kind: yaml.MappingNode}
		root.Content = append(root.Content, scalar("store"), st)
	}
	n := child(st, "measured")
	if n == nil {
		n = &yaml.Node{}
		st.Content = append(st.Content, scalar("measured"), n)
	}
	m := c.Store
	if sc.Spec.Strict {
		m.ThrottlePerS = 0
	}
	if err := n.Encode(m); err != nil {
		return Scenario{}, err
	}
	raw, err := yaml.Marshal(&doc)
	if err != nil {
		return Scenario{}, err
	}
	return LoadScenario(sc.File, raw)
}

func child(m *yaml.Node, key string) *yaml.Node {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}
