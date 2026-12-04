import type { Exporter } from './api';

// The overview chart plots one interface of one device, and both are identified
// by the operator's names: the exporter label and the interface label. Nothing in
// the picker shows an address, because the address a flow arrives from is a
// transport detail — a NAT or load-balancer hop in front of the collector
// rewrites it — and showing it invites the reader to trust a name that may not
// match what is stored.
//
// This replaces an earlier scheme keyed on "address@index", which tied the chart
// to whichever address the export happened to arrive from and left every option
// empty whenever that address was not the configured one.
export type InterfaceOption = {
  // Stable identity: exporter label and interface index. Used in the URL.
  key: string;
  // Exporter label, or the raw address when the exporter has no label.
  exporter: string;
  exporterLabel: string;
  index: string;
  // Interface name from configuration, e.g. "wan". Falls back to "Interface N".
  name: string;
  // Interface name exactly as configured, "" when unnamed.
  configuredName: string;
  wan: boolean;
  observed: boolean;
};

// exporterKey names an exporter by its label, falling back to its first address
// so a device without a label is still selectable.
function exporterKey(exporter: Exporter): string {
  const label = (exporter.label ?? '').trim();
  if (label) return label;
  return (exporter.addresses?.[0] ?? exporter.address ?? '').trim();
}

export function exporterDisplayName(exporter: Exporter): string {
  const label = (exporter.label ?? '').trim();
  if (label) return label;
  const address = (exporter.addresses?.[0] ?? exporter.address ?? '').trim();
  return address || 'unnamed exporter';
}

// isWanName recognises the WAN interface however it is spelled: "wan", "wan1",
// "WAN_1", "wan-1".
export function isWanName(name: string): boolean {
  return /^wan(?:[ _-]?\d+)?$/i.test(name.trim());
}

// buildInterfaceOptions flattens every configured exporter's interface map into
// one list. Options are keyed by (exporter, index), because two devices can both
// have an interface 1 and they are different interfaces.
export function buildInterfaceOptions(exporters: Exporter[]): InterfaceOption[] {
  const out: InterfaceOption[] = [];
  for (const exporter of exporters) {
    const exporterLabel = exporterKey(exporter);
    if (!exporterLabel) continue;
    for (const [rawIndex, rawName] of Object.entries(exporter.interfaces ?? {})) {
      const index = String(Number(rawIndex));
      if (!(Number(index) > 0)) continue;
      const configuredName = (rawName ?? '').trim();
      out.push({
        key: `${exporterLabel}@${index}`,
        exporter: exporterLabel,
        exporterLabel: exporterDisplayName(exporter),
        index,
        name: configuredName || `Interface ${index}`,
        configuredName,
        wan: isWanName(configuredName),
        observed: exporter.observed,
      });
    }
  }
  return out.sort(
    (a, b) => a.exporterLabel.localeCompare(b.exporterLabel)
      || a.name.localeCompare(b.name, undefined, { numeric: true })
      || Number(a.index) - Number(b.index),
  );
}

// parseInterfaceKey reads a selection back out of a URL value. It accepts the
// current "label@index" form and the older "address@index" form, mapping the
// latter onto the label of the exporter that claims that address, so a bookmarked
// link keeps working instead of silently resetting to "all".
export function parseInterfaceKey(
  options: InterfaceOption[],
  key: string,
  exporters: Exporter[] = [],
): InterfaceOption | undefined {
  const trimmed = key.trim();
  if (!trimmed || trimmed === 'all') return undefined;
  const exact = options.find((option) => option.key === trimmed);
  if (exact) return exact;
  const at = trimmed.lastIndexOf('@');
  if (at < 0) return undefined;
  const prefix = trimmed.slice(0, at);
  const index = trimmed.slice(at + 1);
  if (!(Number(index) > 0)) return undefined;
  // Current form: the prefix is already a label. Pick that exporter's option.
  const byLabel = options.find((option) => option.exporter === prefix && option.index === index);
  if (byLabel) return byLabel;
  // Legacy form: the prefix is an address. Find the exporter claiming it.
  const legacy = legacyExporterLabel(exporters, prefix);
  if (legacy) {
    return options.find((option) => option.exporter === legacy && option.index === index);
  }
  return undefined;
}

// legacyExporterLabel maps an address to the label of the exporter whose
// configured addresses include it verbatim. A block match needs the server, so
// only exact entries are recognised here; anything else falls through to the
// default selection rather than guessing.
function legacyExporterLabel(exporters: Exporter[], address: string): string {
  for (const exporter of exporters) {
    const addresses = exporter.addresses ?? [exporter.address];
    if (addresses.some((candidate) => (candidate ?? '').trim() === address)) {
      return exporterKey(exporter);
    }
  }
  return '';
}

// defaultInterface picks what to chart when the link names nothing: the WAN
// interface of an exporter that has actually been seen, falling back to any
// configured WAN, then to nothing (the "all reported traffic" chart).
export function defaultInterface(options: InterfaceOption[]): InterfaceOption | undefined {
  return options.find((option) => option.wan && option.observed)
    ?? options.find((option) => option.wan);
}

// resolveInterface answers two separate questions the chart needs, and keeps them
// separate on purpose:
//
//   - key (string | undefined): what to request. An index in the link is enough to
//     request, so the first frame does not wait for the exporter list and a failed
//     exporter request cannot leave the chart empty forever.
//   - option: the resolved configuration, used only for the label and the
//     Download/Upload naming.
export function resolveInterface(
  options: InterfaceOption[],
  key: string,
  exporters: Exporter[] = [],
): { key?: string; option?: InterfaceOption } {
  const trimmed = key.trim();
  // `all` is the reader asking for the unfiltered chart. An empty value is not a
  // request at all: it is a fresh visit, and the overview's default is the WAN
  // interface. Collapsing the two is a regression — it silently turned the
  // default view into "all reported traffic".
  if (trimmed === 'all') return {};
  const option = parseInterfaceKey(options, key, exporters);
  if (option) return { key: option.key, option };
  const fallback = defaultInterface(options);
  if (!trimmed) return fallback ? { key: fallback.key, option: fallback } : {};
  // A legacy "address@index" link before the exporter list arrives: the index is
  // still requestable, so the chart can start on the right interface.
  const at = trimmed.lastIndexOf('@');
  const index = at >= 0 ? trimmed.slice(at + 1) : trimmed;
  if (Number(index) > 0 && fallback) return { key: `${fallback.exporter}@${Number(index)}` };
  if (fallback) return { key: fallback.key, option: fallback };
  return {};
}
