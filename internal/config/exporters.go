package config

import (
	"fmt"
	"net/netip"
	"strings"
)

// parseExporterBlock reports whether raw names a CIDR block rather than a single
// address, and returns the block with its host bits masked off so two spellings
// of the same network compare equal.
func parseExporterBlock(raw string) (netip.Prefix, bool) {
	trimmed := strings.TrimSpace(raw)
	if !strings.Contains(trimmed, "/") {
		return netip.Prefix{}, false
	}
	prefix, err := netip.ParsePrefix(trimmed)
	if err != nil {
		return netip.Prefix{}, false
	}
	if prefix.Addr().Is4In6() {
		if bits := prefix.Bits() - 96; bits >= 0 && bits <= 32 {
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), bits)
		}
	}
	return prefix.Masked(), true
}

// describeExporter names an exporter in a validation error so the operator can
// find the offending entry without counting list indexes.
func describeExporter(index int, label string) string {
	if label = strings.TrimSpace(label); label != "" {
		return fmt.Sprintf("exporters[%d] (%s)", index, label)
	}
	return fmt.Sprintf("exporters[%d]", index)
}

// ExporterMatcher resolves the source address a flow arrived from to the
// configured exporter that claims it.
//
// Matching order is exact address, then the longest covering block. That order
// is deliberate: an explicit address always wins over a block that happens to
// cover it, so a specific device can be singled out of a range that an adjacent
// entry claims — a collector reached through a proxy can be named exactly while
// the range covers the rest.
type ExporterMatcher struct {
	exact   map[netip.Addr]Exporter
	blocks  []matchedBlock
	byLabel map[string]Exporter
	// order keeps the configured labels in the order the operator wrote them, so
	// a picker built from it does not reshuffle between requests.
	order []string
}

type matchedBlock struct {
	prefix   netip.Prefix
	exporter Exporter
}

// NewExporterMatcher builds the lookup used by ingest and the API. Configs that
// failed validation produce a matcher that simply matches nothing beyond what is
// still parseable, so a bad entry never labels another device's flows.
func NewExporterMatcher(exporters []Exporter) *ExporterMatcher {
	m := &ExporterMatcher{
		exact:   make(map[netip.Addr]Exporter, len(exporters)),
		blocks:  make([]matchedBlock, 0, len(exporters)),
		byLabel: make(map[string]Exporter, len(exporters)),
	}
	for _, exporter := range exporters {
		if label := strings.TrimSpace(exporter.Label); label != "" {
			if _, taken := m.byLabel[label]; !taken {
				m.byLabel[label] = exporter
				m.order = append(m.order, label)
			}
		}
		for _, raw := range exporter.Address {
			if prefix, ok := parseExporterBlock(raw); ok {
				m.blocks = append(m.blocks, matchedBlock{prefix: prefix, exporter: exporter})
				continue
			}
			addr, err := netip.ParseAddr(strings.TrimSpace(raw))
			if err != nil {
				continue
			}
			m.exact[addr.Unmap()] = exporter
		}
	}
	// Longest prefix first, so the first covering block found is the most
	// specific one. Stable for equal lengths by insertion order.
	for i := 1; i < len(m.blocks); i++ {
		for j := i; j > 0 && m.blocks[j].prefix.Bits() > m.blocks[j-1].prefix.Bits(); j-- {
			m.blocks[j], m.blocks[j-1] = m.blocks[j-1], m.blocks[j]
		}
	}
	return m
}

// Resolve returns the exporter claiming addr, if any.
func (m *ExporterMatcher) Resolve(addr netip.Addr) (Exporter, bool) {
	if m == nil {
		return Exporter{}, false
	}
	addr = addr.Unmap()
	if exporter, ok := m.exact[addr]; ok {
		return exporter, true
	}
	for _, block := range m.blocks {
		if block.prefix.Contains(addr) {
			return block.exporter, true
		}
	}
	return Exporter{}, false
}

// ResolveString resolves a textual address, which is how stored flows and query
// filters carry it. An unparseable value matches nothing.
func (m *ExporterMatcher) ResolveString(raw string) (Exporter, bool) {
	if m == nil {
		return Exporter{}, false
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil {
		return Exporter{}, false
	}
	return m.Resolve(addr)
}

// Label resolves addr to its exporter label, or "" when no exporter claims it.
func (m *ExporterMatcher) Label(addr netip.Addr) string {
	exporter, ok := m.Resolve(addr)
	if !ok {
		return ""
	}
	return strings.TrimSpace(exporter.Label)
}

// LabelForString is Label for a textual address.
func (m *ExporterMatcher) LabelForString(raw string) string {
	exporter, ok := m.ResolveString(raw)
	if !ok {
		return ""
	}
	return strings.TrimSpace(exporter.Label)
}

// InterfaceLabels returns the interface names configured for addr's exporter.
func (m *ExporterMatcher) InterfaceLabels(addr netip.Addr) (string, map[uint32]string) {
	exporter, ok := m.Resolve(addr)
	if !ok {
		return "", nil
	}
	return strings.TrimSpace(exporter.Label), exporter.Interfaces
}

// InterfaceLabelsString is InterfaceLabels for a textual address.
func (m *ExporterMatcher) InterfaceLabelsString(raw string) (string, map[uint32]string) {
	exporter, ok := m.ResolveString(raw)
	if !ok {
		return "", nil
	}
	return strings.TrimSpace(exporter.Label), exporter.Interfaces
}

// ByLabel returns the first exporter carrying label.
func (m *ExporterMatcher) ByLabel(label string) (Exporter, bool) {
	if m == nil {
		return Exporter{}, false
	}
	exporter, ok := m.byLabel[strings.TrimSpace(label)]
	return exporter, ok
}

// Labels lists the configured exporter labels in configuration order, without
// duplicates.
func (m *ExporterMatcher) Labels() []string {
	if m == nil {
		return nil
	}
	return append([]string(nil), m.order...)
}
