package config

import (
	"net/netip"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestExporterAddressAcceptsScalarAndList(t *testing.T) {
	cfg := Default()
	err := yaml.Unmarshal([]byte(`
exporters:
  - address: "192.0.2.1"
    label: single
  - address: ["198.51.100.7", "10.0.0.0/8"]
    label: ranged
`), &cfg)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := len(cfg.Exporters); got != 2 {
		t.Fatalf("got %d exporters, want 2", got)
	}
	if got := cfg.Exporters[0].Address; len(got) != 1 || got[0] != "192.0.2.1" {
		t.Fatalf("scalar address = %v, want [192.0.2.1]", got)
	}
	if got := cfg.Exporters[1].Address; len(got) != 2 || got[1] != "10.0.0.0/8" {
		t.Fatalf("list address = %v", got)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
}

func TestExporterAddressRejectsBadEntries(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want string
	}{
		{"empty list", "exporters:\n  - address: []\n    label: a\n", "at least one address"},
		{"not an address", "exporters:\n  - address: \"not-an-ip\"\n    label: a\n", "not an IP address or a CIDR block"},
		{"bad cidr", "exporters:\n  - address: \"10.0.0.0/33\"\n    label: a\n", "not an IP address or a CIDR block"},
		{"duplicate address", "exporters:\n  - address: \"192.0.2.1\"\n    label: a\n  - address: \"192.0.2.1\"\n    label: b\n", "duplicate exporter"},
		{"duplicate block", "exporters:\n  - address: \"10.0.0.0/8\"\n    label: a\n  - address: \"10.0.0.0/8\"\n    label: b\n", "already claimed by"},
		{"same block other spelling", "exporters:\n  - address: \"10.0.0.0/8\"\n    label: a\n  - address: \"10.1.2.3/8\"\n    label: b\n", "already claimed by"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			if err := yaml.Unmarshal([]byte(tc.yaml), &cfg); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("validate accepted %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// An explicit address and a block do not collide: the address wins for its own
// IP, so one device inside a range can be singled out.
func TestExporterAddressAllowsAddressInsideAnotherBlock(t *testing.T) {
	cfg := Default()
	if err := yaml.Unmarshal([]byte(`
exporters:
  - address: "10.0.0.0/8"
    label: collector-hops
  - address: "10.9.9.9"
    label: specific
`), &cfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	m := NewExporterMatcher(cfg.Exporters)
	if got, _ := m.ByLabel("specific"); got.Label != "specific" {
		t.Fatalf("specific exporter missing")
	}
}

func TestExporterMatcherPrefersExactThenLongestPrefix(t *testing.T) {
	exporters := []Exporter{
		{Address: AddressList{"10.0.0.0/8"}, Label: "wide", Interfaces: map[uint32]string{1: "wide1"}},
		{Address: AddressList{"10.244.0.0/16"}, Label: "narrow", Interfaces: map[uint32]string{1: "narrow1"}},
		{Address: AddressList{"10.244.0.92"}, Label: "exact", Interfaces: map[uint32]string{1: "exact1"}},
	}
	m := NewExporterMatcher(exporters)

	for _, tc := range []struct {
		addr string
		want string
	}{
		{"10.244.0.92", "exact"},        // explicit address wins over both blocks
		{"10.244.0.93", "narrow"},       // longest prefix inside 10/8
		{"10.9.9.9", "wide"},            // only the wide block covers it
		{"192.0.2.1", ""},               // unclaimed
		{"::ffff:10.244.0.92", "exact"}, // IPv4-mapped form resolves the same
	} {
		if got := m.LabelForString(tc.addr); got != tc.want {
			t.Fatalf("%s -> %q, want %q", tc.addr, got, tc.want)
		}
	}

	_, interfaces := m.InterfaceLabels(mustAddr(t, "10.244.0.92"))
	if interfaces[1] != "exact1" {
		t.Fatalf("interface labels came from the wrong exporter: %v", interfaces)
	}
}

func TestExporterMatcherLabelsFollowConfigurationOrder(t *testing.T) {
	m := NewExporterMatcher([]Exporter{
		{Address: AddressList{"192.0.2.1"}, Label: "zeta"},
		{Address: AddressList{"192.0.2.2"}, Label: "alpha"},
		{Address: AddressList{"192.0.2.3"}, Label: "zeta"}, // duplicate label ignored
	})
	if got := m.Labels(); len(got) != 2 || got[0] != "zeta" || got[1] != "alpha" {
		t.Fatalf("labels = %v, want [zeta alpha] in configuration order", got)
	}
}

func TestExporterMatcherSurvivesInvalidEntries(t *testing.T) {
	// Validate rejects these, but the matcher must not panic or mislabel if it is
	// ever built from an unvalidated config.
	m := NewExporterMatcher([]Exporter{
		{Address: AddressList{"garbage", "10.0.0.0/8"}, Label: "ok"},
	})
	if got := m.LabelForString("10.1.1.1"); got != "ok" {
		t.Fatalf("valid block in a partly invalid entry was ignored: %q", got)
	}
	var nilMatcher *ExporterMatcher
	if got := nilMatcher.LabelForString("10.1.1.1"); got != "" {
		t.Fatalf("nil matcher returned %q", got)
	}
}

func mustAddr(t *testing.T, raw string) netip.Addr {
	t.Helper()
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", raw, err)
	}
	return addr
}
