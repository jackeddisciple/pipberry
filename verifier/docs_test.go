package verifier

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestTheDocsListEveryCheck(t *testing.T) {
	doc, err := os.ReadFile("../docs/verifier.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range Checks() {
		deep := ""
		if c.Deep {
			deep = ", deep"
		}
		about := strings.ReplaceAll(string(doc), "`", "")
		if row := fmt.Sprintf("| %s | %s%s | %s |\n", c.Code, c.Severity, deep, c.About); !strings.Contains(about, row) {
			t.Errorf("docs/verifier.md does not say %s", row)
		}
	}
}
