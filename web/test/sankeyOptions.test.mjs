import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { sankeyClickNodes, sankeyFilters, sankeyOption } from '../src/components/sankeyOptions.ts';
import { topPageBounds } from '../src/topPageBounds.ts';

const node = (id, side, key = id, extra = {}) => ({ id, side, key, label: `label ${id}`, other: false, value: 2048, ...extra });
const result = (nodes, links = []) => ({ dimension: 'host', metric: 'bytes', nodes, links });

for (const [dimension, left, right, leftFilter, rightFilter] of [
  ['host', 'source', 'destination', 'src_host', 'dst_host'],
  ['vlan', 'input', 'output', 'input_vlan', 'output_vlan'],
  ['interface', 'ingress', 'egress', 'input_interface', 'output_interface'],
]) {
  test(`${dimension} node and link clicks use directional raw keys`, () => {
    const extra = dimension === 'interface' ? { exporter: '192.0.2.1' } : {};
    const a = node('a', left, 'left-key', extra), b = node('b', right, 'right-key', extra);
    const byId = new Map([[a.id, a], [b.id, b]]);
    const exporter = dimension === 'interface' ? { exporter: '192.0.2.1' } : {};
    assert.deepEqual(sankeyFilters(dimension, sankeyClickNodes(byId, { name: 'a' })), { [leftFilter]: 'left-key', ...exporter });
    assert.deepEqual(sankeyFilters(dimension, sankeyClickNodes(byId, { name: 'b' })), { [rightFilter]: 'right-key', ...exporter });
    assert.deepEqual(sankeyFilters(dimension, sankeyClickNodes(byId, { name: '', dataType: 'edge', data: { source: 'a', target: 'b' } })),
      { [leftFilter]: 'left-key', [rightFilter]: 'right-key', ...exporter });
  });
}

test('Other, empty keys and unknown nodes cannot navigate, including either edge endpoint', () => {
  const nodes = [node('ok', 'source'), node('other', 'destination', 'other', { other: true }), node('empty', 'destination', '')];
  const byId = new Map(nodes.map((n) => [n.id, n]));
  for (const id of ['other', 'empty', 'missing']) {
    assert.deepEqual(sankeyClickNodes(byId, { name: id }), []);
    for (const [source, target] of [['ok', id], [id, 'ok']]) {
      assert.deepEqual(sankeyClickNodes(byId, { name: '', dataType: 'edge', data: { source, target } }), []);
    }
  }
  assert.deepEqual(sankeyClickNodes(byId, { name: '', dataType: 'edge' }), []);
});

test('interface exporter is optional and last nonempty exporter wins', () => {
  assert.deepEqual(sankeyFilters('interface', [node('a', 'ingress', '3'), node('b', 'egress', '4', { exporter: 'router' })]),
    { input_interface: '3', output_interface: '4', exporter: 'router' });
  assert.deepEqual(sankeyFilters('interface', [node('a', 'ingress', '3', { exporter: 'one' }), node('b', 'egress', '4', { exporter: 'two' })]).exporter, 'two');
});

test('ranked nodes retain top ten order on each side and Other stays last', () => {
  const left = Array.from({ length: 10 }, (_, i) => node(`l${i}`, 'source'));
  const right = Array.from({ length: 10 }, (_, i) => node(`r${i}`, 'destination'));
  const nodes = [node('lo', 'source', '', { other: true }), ...left, node('ro', 'destination', '', { other: true }), ...right];
  const series = sankeyOption('host', 'bytes', result(nodes), []).series[0];
  assert.deepEqual(series.data.map((n) => n.name), [...left, ...right, nodes[0], nodes[11]].map((n) => n.id));
  assert.equal(series.layoutIterations, 0);
  assert.deepEqual(series.data[0].label, { position: 'left', align: 'right' });
  assert.deepEqual(series.data[10].label, { position: 'right', align: 'left' });
  assert.equal(series.data[20].itemStyle.color, '#64748b');
  assert.equal(nodes[0].id, 'lo'); // input was not sorted in place
});

test('node and edge adjacency focus, line opacity and continuous two-line hit area', () => {
  const a = node('a', 'source'), b = node('b', 'destination');
  const series = sankeyOption('host', 'bytes', result([a, b], [{ source: 'a', target: 'b', value: 42 }]), []).series[0];
  assert.ok(series.data.every((n) => n.emphasis.focus === 'adjacency'));
  assert.equal(series.links[0].emphasis.focus, 'adjacency');
  assert.equal(series.lineStyle.opacity, 0.38);
  assert.equal(series.emphasis.lineStyle.opacity, 0.85);
  assert.equal(series.blur.lineStyle.opacity, 0.02);
  assert.equal(series.label.backgroundColor, 'rgba(0,0,0,0)');
  assert.deepEqual(series.label.padding, [1, 2]);
  assert.equal(series.label.lineHeight, 14);
  assert.equal(series.label.formatter({ name: 'a' }), '{name|label a}\n{value|2.0 KiB}');
});

test('tooltip escapes HTML for nodes, edges and unknown IDs', () => {
  const a = node('a', 'source', 'a', { label: `<&>"'` });
  const opt = sankeyOption('host', 'bytes', result([a]), []);
  const tooltip = opt.tooltip.formatter;
  assert.equal(tooltip({ name: 'a', value: 1024, data: {} }), '&lt;&amp;&gt;&quot;&#39;<br/>1.0 KiB');
  assert.equal(tooltip({ name: '', dataType: 'edge', value: 1, data: { source: 'a', target: '<unknown>' } }), '&lt;&amp;&gt;&quot;&#39; → &lt;unknown&gt;<br/>1 B');
});

test('rich labels sanitize directives and newlines, shorten Unicode, and display selected metric', () => {
  const a = node('a', 'source', 'a', { label: 'a{b}|c\nd\re', value: 1234 });
  const b = node('b', 'source', 'b', { label: '😀'.repeat(20), value: 1000001 });
  const series = sankeyOption('host', 'packets', result([a, b]), []).series[0];
  assert.equal(series.label.formatter({ name: 'a' }), '{name|a b  c d e}\n{value|1,234 packets}');
  assert.equal(series.label.formatter({ name: 'b' }), `{name|${'😀'.repeat(18)}…}\n{value|1M packets}`);
  assert.equal(sankeyOption('host', 'flows', result([a]), []).series[0].label.formatter({ name: 'a' }).endsWith('{value|1,234 flows}'), true);
  assert.equal(series.label.formatter({ name: '{x}|\n' }), '{name| x   }\n{value|0 packets}');
});

test('interface metadata labels are sanitized for rich text and escaped in tooltip', () => {
  const a = node('a', 'ingress', '7', { exporter: '192.0.2.1' });
  const exporters = [{ address: '192.0.2.1', label: '<router>', interfaces: { '7': '{wan}|x' } }];
  const opt = sankeyOption('interface', 'bytes', result([a]), exporters);
  assert.equal(opt.tooltip.formatter({ name: 'a', value: 1, data: {} }), '{wan}|x (7) @ &lt;router&gt; (192.0.2.1)<br/>1 B');
  assert.equal(opt.series[0].label.formatter({ name: 'a' }), '{name| wan  x @ 192….2.1}\n{value|2.0 KiB}');
});

test('Hosts requests always use server top ten; other tables remain paginated', () => {
  for (const page of [0, 1, 99]) assert.deepEqual(topPageBounds('hosts', page), [10, 0]);
  for (const view of ['interfaces', 'vlans', 'protocols']) {
    assert.deepEqual(topPageBounds(view, 0), [50, 0]);
    assert.deepEqual(topPageBounds(view, 3), [50, 150]);
  }
});
