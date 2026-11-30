package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The SQL version of pg_quicksilver is written in four places that must agree: the control file's
// default_version, the install script it names, the library's QS_SQL_VERSION, and this sidecar's
// extSQLVersion. A bump that changes one of them and not the others is caught here.
func TestExtensionSQLVersionAgrees(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "ext", "pg_quicksilver")

	control, err := os.ReadFile(filepath.Join(dir, "pg_quicksilver.control"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^default_version\s*=\s*'([^']+)'`).FindSubmatch(control)
	if m == nil {
		t.Fatal("pg_quicksilver.control has no default_version")
	}
	version := string(m[1])
	if version != extSQLVersion {
		t.Errorf("default_version is %s but the sidecar expects %s (extSQLVersion)", version, extSQLVersion)
	}

	src, err := os.ReadFile(filepath.Join(dir, "pg_quicksilver.c"))
	if err != nil {
		t.Fatal(err)
	}
	c := regexp.MustCompile(`(?m)^#define\s+QS_SQL_VERSION\s+"([^"]+)"`).FindSubmatch(src)
	if c == nil {
		t.Fatal("pg_quicksilver.c has no QS_SQL_VERSION")
	}
	if string(c[1]) != version {
		t.Errorf("QS_SQL_VERSION is %s but default_version is %s", c[1], version)
	}

	// The install script for this version, and the upgrade script into it from 0.1 (the
	// release that had no version of its own), must both be shipped by the Makefile.
	install := "pg_quicksilver--" + version + ".sql"
	if _, err := os.Stat(filepath.Join(dir, install)); err != nil {
		t.Errorf("no install script %s: %v", install, err)
	}
	upgrade := "pg_quicksilver--0.1--" + version + ".sql"
	if _, err := os.Stat(filepath.Join(dir, upgrade)); err != nil {
		t.Errorf("no upgrade script %s: %v", upgrade, err)
	}
	mk, err := os.ReadFile(filepath.Join(dir, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{install, upgrade} {
		if !strings.Contains(string(mk), f) {
			t.Errorf("Makefile DATA does not install %s", f)
		}
	}
}
