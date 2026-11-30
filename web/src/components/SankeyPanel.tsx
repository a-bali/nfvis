import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { api, type ChartMetric, type Exporter, type Range, type Sankey, type SankeyDimension, type SankeyNode } from '../api';
import { Chart } from './Chart';
import { sankeyClickNodes, sankeyOption, sides } from './sankeyOptions';
import { createSankeyHover, sankeyRequestRange, shouldLoadSankey, shouldPollSankey } from './sankeyRefresh';

export function SankeyPanel({ dimension, range, rangeKey, exporters, paused, visible, fixedRange, rollingPreset, openStart, onNavigate }: {
  dimension: SankeyDimension; range: Range; rangeKey: string; exporters: Exporter[]; paused: boolean; visible: boolean; fixedRange: boolean; rollingPreset: boolean; openStart: boolean;
  onNavigate: (nodes: SankeyNode[]) => void;
}) {
  const [expanded, setExpanded] = useState(true);
  const [metric, setMetric] = useState<ChartMetric>('bytes');
  const [result, setResult] = useState<Sankey | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const latestRange = useRef(range);
  const hover = useRef(createSankeyHover<Sankey>());
  // React calls this with null whenever the scroll wrapper is removed, even if
  // no mouseleave event was delivered (collapse, loading, or unmount).
  const chartRef = useCallback((element: HTMLDivElement | null) => {
    if (!element) hover.current.reset();
  }, []);
  const [refresh, setRefresh] = useState(0);
  const lastQuery = useRef('');
  const initialPending = useRef(false);
  const previous = useRef<{ paused: boolean; visible: boolean; expanded: boolean; refresh: number } | null>(null);
  latestRange.current = range;

  useEffect(() => {
    const before = previous.current;
    previous.current = { paused, visible, expanded, refresh };
    const query = JSON.stringify([dimension, metric, rangeKey]);
    const changed = lastQuery.current !== query;
    if (!shouldLoadSankey({ paused, visible, expanded, refresh }, before, changed)) {
      hover.current.reset();
      setLoading(false);
      return;
    }
    if (changed) {
      // A different query replaces the graph and must not apply a deferred result.
      hover.current.reset();
      initialPending.current = true;
    }
    lastQuery.current = query;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let active = false;
    let first = initialPending.current;
    const load = async () => {
      if (active || controller.signal.aborted) return;
      active = true;
      if (first) { setResult(null); setError(''); setLoading(true); }
      try {
        // The parent's rolling range may still reflect the last tick when a tab
        // resumes. Compute its end at request time rather than fetching stale data.
        const requestRange = sankeyRequestRange(latestRange.current, fixedRange, rollingPreset, openStart, Date.now());
        const data = await api.sankey(requestRange, dimension, metric, controller.signal);
        if (!controller.signal.aborted) {
          // Replacing an ECharts option clears its hover state. Keep the current
          // graph until the pointer leaves, then apply the most recent refresh.
          if (hover.current.receive(data)) setResult(data);
          setError('');
        }
      } catch (err) {
        if (!controller.signal.aborted) {
          // Removing the chart also removes its mouse-leave handler.
          hover.current.reset();
          setResult(null);
          setError(err instanceof Error ? err.message : String(err));
        }
      } finally {
        active = false;
        if (!controller.signal.aborted) {
          setLoading(false);
          initialPending.current = false;
          first = false;
          if (shouldPollSankey(paused, visible, fixedRange)) timer = setTimeout(load, 5000);
        }
      }
    };
    void load();
    return () => { controller.abort(); if (timer) clearTimeout(timer); };
  }, [dimension, metric, rangeKey, expanded, paused, visible, fixedRange, rollingPreset, openStart, refresh]);

  const nodes = useMemo(() => result?.nodes ?? [], [result]);
  const byId = useMemo(() => new Map(nodes.map((node) => [node.id, node])), [nodes]);
  const count = Math.max(...sides[dimension].map((side) => nodes.filter((n) => n.side === side).length), 1);
  const height = Math.max(280, count * 48 + 30);
  // Exporter metadata is polled as fresh objects; only rebuild when its content
  // changes, otherwise an unrelated refresh would clear ECharts hover state.
  const exporterKey = dimension === 'interface' ? JSON.stringify(exporters) : '';
  const option = useMemo(() => sankeyOption(dimension, metric, result, exporters), [dimension, metric, result, exporterKey]);
  const click = (p: { name: string; dataType?: string; data?: unknown }) => {
    const selected = sankeyClickNodes(byId, p);
    if (selected.length) onNavigate(selected);
  };
  return <section className={`panel sankey-panel${expanded ? '' : ' compact'}`}>
    <div className="panel-head">
      <div className="panel-head-left">
        <button className="sankey-title" type="button" aria-expanded={expanded} onClick={() => setExpanded((v) => !v)}>
          <span className="sankey-chevron" aria-hidden="true">{expanded ? '▾' : '▸'}</span><h2>Traffic flow</h2>
        </button>
      </div>
      {expanded && <div className="panel-head-right"><button type="button" aria-label="Refresh traffic flow" onClick={() => setRefresh((v) => v + 1)}>Refresh</button><div className="segmented" aria-label="Sankey metric">
        {(['bytes', 'packets', 'flows'] as const).map((m) => <button key={m} type="button" className={metric === m ? 'active' : ''} aria-pressed={metric === m} onClick={() => setMetric(m)}>{m[0].toUpperCase() + m.slice(1)}</button>)}
      </div></div>}
    </div>
    {expanded && <>
      {result?.limitation && <div className="sankey-notice" role="status">{result.limitation}</div>}
      {error && <div className="sankey-error" role="alert">{error}</div>}
      {loading ? <div className="sankey-state" role="status">Loading traffic flow…</div> : nodes.length ? <>
        <div className="sankey-sides"><span>{sides[dimension][0]}</span><span>{sides[dimension][1]}</span></div>
        <div ref={chartRef} className="sankey-scroll" onMouseEnter={() => { hover.current.enter(); }} onMouseLeave={() => {
          const pending = hover.current.leave();
          if (pending) setResult(pending);
        }}><div className="sankey-canvas"><Chart option={option} height={height} onItemClick={click} resetKey={`${dimension}:${metric}`} /></div></div>
      </> : !error && <div className="sankey-state">No traffic relationships in this range.</div>}
    </>}
  </section>;
}
