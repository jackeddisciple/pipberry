package profiles

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
)

func TestEveryBuiltInProfileLoads(t *testing.T) {
	names := Names()
	if !slices.Equal(names, []string{"aws-s3", "cloudflare-r2", "minio"}) {
		t.Fatalf("names %v", names)
	}
	for _, n := range names {
		p, err := Load(n)
		if err != nil || p.Provider != n {
			t.Fatalf("%s: %+v %v", n, p, err)
		}
		if p.Enforced.Source == "" {
			t.Errorf("%s does not say what it holds a role to", n)
		}
		byPath, err := Load("./" + n + ".yaml")
		if err != nil || byPath.Provider != p.Provider {
			t.Fatalf("%s by path: %v", n, err)
		}
	}
	if _, err := Load("gcs"); err == nil || !strings.Contains(err.Error(), "minio") {
		t.Fatalf("unknown profile: %v", err)
	}
	if _, err := Load("missing.yaml"); err == nil {
		t.Fatal("loaded a missing file")
	}
}

func TestTheEndpointGivesTheProviderAway(t *testing.T) {
	for endpoint, want := range map[string]string{
		"": "aws-s3", "https://s3.eu-west-1.amazonaws.com": "aws-s3", "https://acct.r2.cloudflarestorage.com": "cloudflare-r2", "https://acct.eu.r2.cloudflarestorage.com:443/x": "cloudflare-r2",
		"http://10.1.2.3:9000": "", "https://r2.cloudflarestorage.com.example.com": "", "https://amazonaws.com.evil.example": "",
	} {
		p, ok := At(endpoint)
		if ok != (want != "") || ok && p.Provider != want {
			t.Errorf("%q is taken for %+v", endpoint, p)
		}
	}
}

// The security page has a column for each provider, and a row for each limit.
func TestTheSecurityPageSaysWhatTheProfilesSay(t *testing.T) {
	page, err := os.ReadFile("../docs/operations/security.md")
	if err != nil {
		t.Fatal(err)
	}
	of := func(claims func(store.Enforced) store.Claim) string {
		row := ""
		for _, name := range []string{"minio", "cloudflare-r2", "aws-s3"} {
			p, err := Load(name)
			if err != nil {
				t.Fatal(err)
			}
			row += map[store.Claim]string{store.ClaimYes: "yes | ", store.ClaimNo: "no | ", store.ClaimTBD: "not known | "}[claims(p.Enforced)]
		}
		return strings.TrimSpace(row)
	}
	for says, claim := range map[string]func(store.Enforced) store.Claim{
		"An agent never deletes":                               func(e store.Enforced) store.Claim { return e.AgentNeverDeletes },
		"An agent overwrites nothing but hints and heartbeats": func(e store.Enforced) store.Claim { return e.AgentOnlyCreates },
		"A collector never writes":                             func(e store.Enforced) store.Claim { return e.CollectorNeverWrites },
		"A collector deletes only what it collects":            func(e store.Enforced) store.Claim { return e.CollectorSparesTheRest },
		"A verifier only reads":                                func(e store.Enforced) store.Claim { return e.VerifierOnlyReads },
		"Nobody reads, writes or deletes outside the prefix":   func(e store.Enforced) store.Claim { return e.NobodyLeavesThePrefix },
		"Nobody lists outside the prefix":                      func(e store.Enforced) store.Claim { return e.NobodyListsBeyondIt },
	} {
		if row := "| " + says + " | " + of(claim) + "\n"; !strings.Contains(string(page), row) {
			t.Errorf("docs/operations/security.md has no row %q", row)
		}
	}
}
