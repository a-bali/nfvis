import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import {
  buildInterfaceOptions,
  defaultInterface,
  exporterDisplayName,
  isWanName,
  parseInterfaceKey,
  resolveInterface,
} from '../src/overviewInterfaces.ts';

// The production shape: the device's exports arrive under an address inside a
// configured block, so its own address never appears in stored flows.
const opnsense = {
  address: '192.168.1.1',
  addresses: ['192.168.1.1', '10.244.0.0/8'],
  label: 'opnsense',
  interfaces: { '1': 'wan', '2': 'lan', '8': 'vlan2' },
  observed: true,
  observed_addresses: ['10.244.0.92'],
};

test('options are named by label and interface, never by address', () => {
  const options = buildInterfaceOptions([opnsense]);
  assert.deepEqual(options.map((o) => o.key), ['opnsense@1', 'opnsense@2', 'opnsense@8'].sort((a, b) => {
    const name = (k) => ({ 'opnsense@1': 'wan', 'opnsense@2': 'lan', 'opnsense@8': 'vlan2' })[k];
    return name(a).localeCompare(name(b), undefined, { numeric: true });
  }));
  for (const option of options) {
    assert.equal(JSON.stringify(option).includes('192.168.1.1'), false, 'no address in an option');
    assert.equal(JSON.stringify(option).includes('10.244'), false, 'no observed address in an option');
  }
  assert.deepEqual(buildInterfaceOptions([opnsense]).map((o) => o.name), ['lan', 'vlan2', 'wan']);
});

test('two devices with the same interface index are different options', () => {
  const second = { address: '192.168.2.1', addresses: ['192.168.2.1'], label: 'backup', interfaces: { '1': 'wan' }, observed: false };
  const options = buildInterfaceOptions([opnsense, second]);
  const wan = options.filter((o) => o.name === 'wan');
  assert.equal(wan.length, 2);
  assert.deepEqual(wan.map((o) => o.key), ['backup@1', 'opnsense@1']);
});

test('an exporter without a label falls back to its first address as its name', () => {
  const unlabelled = { address: '10.0.0.9', addresses: ['10.0.0.9'], interfaces: { '3': 'vlan30' }, observed: true };
  const [only] = buildInterfaceOptions([unlabelled]);
  assert.equal(only.key, '10.0.0.9@3');
  assert.equal(exporterDisplayName(unlabelled), '10.0.0.9');
});

test('index 0 and malformed indexes are not offered', () => {
  const odd = { address: '10.0.0.11', label: 'odd', interfaces: { '0': 'unknown', 'x': 'nope', '7': 'vlan7' }, observed: true };
  assert.deepEqual(buildInterfaceOptions([odd]).map((o) => o.key), ['odd@7']);
});

test('a link naming an exporter label resolves without any address lookup', () => {
  const options = buildInterfaceOptions([opnsense]);
  assert.equal(parseInterfaceKey(options, 'opnsense@1').name, 'wan');
  assert.equal(parseInterfaceKey(options, 'opnsense@8').name, 'vlan2');
});

test('a link written against the old address@index scheme still resolves', () => {
  const options = buildInterfaceOptions([opnsense]);
  // 192.168.1.1 is the configured exact address of opnsense.
  assert.equal(parseInterfaceKey(options, '192.168.1.1@1', [opnsense]).name, 'wan');
  // An address that is only covered by the block cannot be resolved locally.
  assert.equal(parseInterfaceKey(options, '10.244.0.92@1', [opnsense]), undefined);
});

test('"all" asks for the unfiltered chart', () => {
  const options = buildInterfaceOptions([opnsense]);
  assert.equal(parseInterfaceKey(options, 'all'), undefined);
  assert.equal(parseInterfaceKey(options, ''), undefined);
  assert.deepEqual(resolveInterface(options, 'all', [opnsense]), {});
});

test('an empty selection is a fresh visit and defaults to the WAN interface', () => {
  // Regression guard: an empty `interface=` used to fall through to "all
  // reported traffic", which silently changed the page's default view.
  const options = buildInterfaceOptions([opnsense]);
  assert.equal(resolveInterface(options, '', [opnsense]).key, 'opnsense@1');
  assert.equal(resolveInterface(options, '   ', [opnsense]).key, 'opnsense@1');
  // Before the exporter list arrives there is still nothing to default to, and
  // the unfiltered chart is the correct first paint.
  assert.deepEqual(resolveInterface([], '', []), {});
  // A URL that explicitly says "all" stays unfiltered.
  assert.deepEqual(resolveInterface(options, 'all', [opnsense]), {});
});

test('an index in the link is requestable before the exporter list arrives', () => {
  // No exporters yet: nothing to name, but the fallback still picks WAN so the
  // request can be issued instead of waiting for /api/v1/exporters.
  assert.deepEqual(resolveInterface([], 'opnsense@1', []), {});
  // With only the default WAN known, the requested index is honoured.
  const options = buildInterfaceOptions([opnsense]);
  assert.equal(resolveInterface(options, 'opnsense@2', [opnsense]).key, 'opnsense@2');
});

test('the default selection prefers a WAN interface that has real data', () => {
  const silent = { address: '192.168.2.1', label: 'backup', interfaces: { '1': 'wan' }, observed: false };
  assert.equal(defaultInterface(buildInterfaceOptions([silent, opnsense])).exporter, 'opnsense');
  assert.equal(defaultInterface(buildInterfaceOptions([silent])).exporter, 'backup');
  assert.equal(defaultInterface([]), undefined);
});

test('WAN naming accepts the spellings a firewall uses', () => {
  for (const name of ['wan', 'WAN', 'wan1', 'WAN_1', 'wan-2', 'wan 3']) assert.equal(isWanName(name), true, name);
  for (const name of ['lan', 'wlan', 'wanx', '']) assert.equal(isWanName(name), false, name);
});
