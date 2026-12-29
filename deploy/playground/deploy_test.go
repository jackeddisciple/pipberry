package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func read(t *testing.T, file string) string {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// Nobody can get a bill for the playground: it starts three things that are free
// to run, keeps everything on its own disk, and lets nobody in unless told to.
func TestTheDeploymentTouchesNothingPaid(t *testing.T) {
	var c struct {
		Services map[string]struct {
			Image       string
			Build       struct{ Context, Dockerfile string }
			Command     string
			Environment map[string]string
			Ports       []string
			Networks    []string
			Profiles    []string
		}
		Networks map[string]struct{ Internal bool }
	}
	raw := read(t, "docker-compose.yml")
	if err := yaml.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	images := map[string]string{"minio": "pgsty/minio", "tunnel": "cloudflare/cloudflared", "playground": ""}
	for name, s := range c.Services {
		want, known := images[name]
		if image, _, _ := strings.Cut(s.Image, ":"); !known || image != want {
			t.Errorf("%s runs %q", name, s.Image)
		}
		for _, p := range s.Ports {
			if !strings.HasPrefix(p, "127.0.0.1:") {
				t.Errorf("%s is open to the network at %s", name, p)
			}
		}
	}
	if len(c.Services) != len(images) || c.Services["playground"].Build.Dockerfile != "deploy/playground/Dockerfile" {
		t.Errorf("%+v", c.Services)
	}
	if got := regexp.MustCompile(`--store (\S+)`).FindStringSubmatch(c.Services["playground"].Command); got == nil || got[1] != "http://minio:9000" || !ownStore(got[1]) {
		t.Errorf("it stores at %q", got)
	}
	if m := c.Services["minio"]; !slices.Equal(m.Networks, []string{"inside"}) || !c.Networks["inside"].Internal || len(m.Ports) != 0 {
		t.Errorf("the store can be reached from %v %v", m.Networks, m.Ports)
	}
	if got := c.Services["tunnel"]; !slices.Equal(got.Profiles, []string{"tunnel"}) || !slices.Equal(got.Networks, []string{"outside"}) {
		t.Errorf("the tunnel is there without being asked for: %+v", got)
	}
	if paid := regexp.MustCompile(`(?i)amazonaws|r2\.cloudflarestorage|AWS_|allow.spend|googleapis|azure`).FindString(raw); paid != "" {
		t.Errorf("there is %q in it", paid)
	}
}

// What it is built and run with is what the rest of the repository uses.
func TestVersionsAreThoseOfTheRepository(t *testing.T) {
	find := func(file, pattern string) string {
		m := regexp.MustCompile(pattern).FindStringSubmatch(read(t, file))
		if m == nil {
			t.Fatalf("%s has no %s", file, pattern)
		}
		return m[1]
	}
	for _, c := range []struct{ here, pattern, there, same string }{
		{"Dockerfile", `golang:([\d.]+)-`, "../../go.mod", `(?m)^go ([\d.]+)$`},
		{"Dockerfile", `(static-debian\S+)`, "../docker/Dockerfile", `(static-debian\S+)`},
		{"docker-compose.yml", `(pgsty/minio:\S+)`, "../docker-compose.yml", `(pgsty/minio:\S+)`},
	} {
		if a, b := find(c.here, c.pattern), find(c.there, c.same); a != b {
			t.Errorf("%s has %s, %s has %s", c.here, a, c.there, b)
		}
	}
}
