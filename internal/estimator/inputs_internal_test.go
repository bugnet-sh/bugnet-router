package estimator

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
)

func TestCatalogBytesNameOnlyTheFilesPackageFields(t *testing.T) {
	p := filepath.Join(t.TempDir(), "packages.json")
	err := os.WriteFile(p, []byte(`{"packages": [
		{"id": "small-10m", "resources": {"vcpu": 2, "memory_mib": 2048, "disk_gib": 10},
			"minutes": 10},
		{"id": "small-10m-more", "resources": {"vcpu": 2, "memory_mib": 2048, "disk_gib": 10},
			"minutes": 10, "extension_of": "small-10m"}
	]}`), 0o644)
	if err != nil {
		t.Fatal(err)
	}
	c, err := catalog.Load(p)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := newCatalogBytes(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Packages []map[string]json.RawMessage `json:"packages"`
	}
	if err := json.Unmarshal(cb.bytes, &doc); err != nil {
		t.Fatal(err)
	}
	// A new key changes catalog_sha256 for an unchanged packages file
	want := []string{"Edge", "EgressAllow", "ExtensionOf", "FixedPrice", "GPUModel", "ID",
		"Minutes", "PriceMicros", "Resources"}
	if len(doc.Packages) != 2 {
		t.Fatalf("packages %d, want 2", len(doc.Packages))
	}
	for _, pkg := range doc.Packages {
		var keys []string
		for k := range pkg {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		if !slices.Equal(keys, want) {
			t.Errorf("package keys %v, want %v", keys, want)
		}
	}
}
