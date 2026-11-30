import type { ChartMetric, Exporter, Sankey, SankeyDimension, SankeyNode } from '../api';
import type { EChartsOption } from 'echarts';

const colors = ['#5eead4', '#38bdf8', '#a78bfa', '#fbbf24', '#fb7185', '#34d399', '#60a5fa', '#c084fc', '#fb923c', '#2dd4bf'];
export const sides = { host: ['source', 'destination'], interface: ['ingress', 'egress'], vlan: ['input', 'output'] } as const;

function amount(value: number, metric: ChartMetric) {
  if (metric === 'bytes') {
    const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
    let i = 0;
    while (value >= 1024 && i < units.length - 1) { value /= 1024; i++; }
    return `${value >= 10 || i === 0 ? value.toFixed(0) : value.toFixed(1)} ${units[i]}`;
  }
  return `${new Intl.NumberFormat('en-US', { notation: value > 1_000_000 ? 'compact' : 'standard', maximumFractionDigits: 1 }).format(value)} ${metric}`;
}

// ECharts tooltips render HTML; labels can originate from external data.
function escapeHTML(value: string) {
  return value.replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]!);
}

function shorten(value: string, max: number) {
  const chars = Array.from(value);
  return chars.length > max ? `${chars.slice(0, max - 1).join('')}…` : value;
}

export function sankeyOption(dimension: SankeyDimension, metric: ChartMetric, result: Sankey | null, exporters: Exporter[]): EChartsOption {
  const nodes = result?.nodes ?? [];
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const nodeLabel = (node: SankeyNode, compact = false) => {
    if (dimension !== 'interface' || node.other) return node.label;
    const exporter = exporters.find((item) => item.address === node.exporter);
    const name = exporter?.interfaces?.[node.key] || node.label;
    const identity = node.exporter || 'Unknown exporter';
    if (compact) {
      const chars = Array.from(identity);
      const shortIdentity = chars.length > 8 ? `${chars.slice(0, 3).join('')}…${chars.slice(-4).join('')}` : identity;
      return `${shorten(name, 8)} @ ${shortIdentity}`;
    }
    return `${name} (${node.key}) @ ${exporter?.label ? `${exporter.label} (${identity})` : identity}`;
  };
  return ({
    animation: false,
    tooltip: { trigger: 'item', formatter: (raw) => {
      const p = raw as { dataType?: string; name: string; value: number; data: { source?: string; target?: string } };
      const display = (id: string) => {
        const node = byId.get(id);
        return escapeHTML(node ? nodeLabel(node) : id);
      };
      const label = p.dataType === 'edge'
        ? `${display(p.data.source ?? '')} → ${display(p.data.target ?? '')}`
        : display(p.name);
      return `${label}<br/>${amount(p.value, metric)}`;
    } },
    series: [{
      type: 'sankey', left: 155, right: 155, top: 15, bottom: 15, nodeWidth: 12, nodeGap: 40,
      // Preserve the API's ranking order rather than letting the layout move Other.
      layoutIterations: 0, draggable: false,
      data: [...nodes].sort((a, b) => Number(a.other) - Number(b.other)).map((node) => ({
        name: node.id, value: node.value,
        emphasis: { focus: 'adjacency' as const },
        itemStyle: { color: node.other ? '#64748b' : colors[nodes.filter((n) => n.side === node.side).indexOf(node) % colors.length], borderWidth: 0 },
        label: { position: node.side === sides[dimension][0] ? 'left' : 'right', align: node.side === sides[dimension][0] ? 'right' : 'left' },
      })),
      // Edge adjacency contains only that edge and its two endpoints.
      links: (result?.links ?? []).map((link) => ({ ...link, emphasis: { focus: 'adjacency' as const } })),
      lineStyle: { color: 'source', opacity: 0.38, curveness: 0.5 },
      emphasis: { lineStyle: { opacity: 0.85 } },
      blur: { lineStyle: { opacity: 0.02 } },
      label: {
        // Give both text lines and the space between them one continuous hit area.
        color: '#cbd5e1', fontSize: 11, lineHeight: 14, backgroundColor: 'rgba(0,0,0,0)', padding: [1, 2],
        formatter: (p: { name: string }) => {
          const node = byId.get(p.name);
          // Rich-text delimiters in external labels must not become formatting directives.
          const label = (node ? nodeLabel(node, true) : p.name).replace(/[{}|\n\r]/g, ' ');
          return `{name|${shorten(label, 19)}}\n{value|${amount(node?.value ?? 0, metric)}}`;
        },
        rich: { name: { lineHeight: 14 }, value: { color: '#8192a9', fontSize: 10, lineHeight: 14 } },
      },
    }],
  });
}

export function sankeyClickNodes(byId: Map<string, SankeyNode>, p: { name: string; dataType?: string; data?: unknown }): SankeyNode[] {
  if (p.dataType === 'edge') {
    const link = p.data as { source?: string; target?: string } | undefined;
    const source = byId.get(link?.source ?? '');
    const target = byId.get(link?.target ?? '');
    return source && target && !source.other && !target.other && source.key && target.key ? [source, target] : [];
  }
  const node = byId.get(p.name);
  return node && !node.other && node.key ? [node] : [];
}

export function sankeyFilters(dimension: string, nodes: SankeyNode[]): Record<string, string> {
  const filters: Record<string, string> = {};
  for (const node of nodes) {
    if (dimension === 'host') filters[node.side === 'source' ? 'src_host' : 'dst_host'] = node.key;
    if (dimension === 'vlan') filters[node.side === 'input' ? 'input_vlan' : 'output_vlan'] = node.key;
    if (dimension === 'interface') {
      filters[node.side === 'ingress' ? 'input_interface' : 'output_interface'] = node.key;
      if (node.exporter) filters.exporter = node.exporter;
    }
  }
  return filters;
}
