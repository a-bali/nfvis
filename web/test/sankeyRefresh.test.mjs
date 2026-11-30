import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { createSankeyHover, sankeyRequestRange, shouldLoadSankey, shouldPollSankey } from '../src/components/sankeyRefresh.ts';

const running = { paused: false, visible: true, expanded: true, refresh: 0 };
const paused = { ...running, paused: true };
const hidden = { ...running, visible: false };

test('hover keeps only the latest refresh until mouseleave', () => {
  const hover = createSankeyHover();
  hover.enter();
  assert.equal(hover.receive('first'), false);
  assert.equal(hover.receive('latest'), false);
  assert.equal(hover.leave(), 'latest');
  assert.equal(hover.leave(), null);
  assert.equal(hover.receive('next'), true);
});

test('chart removal while hovered discards deferred data and expansion displays the next load', () => {
  const hover = createSankeyHover();
  let displayed = 'initial';
  const receive = (value) => { if (hover.receive(value)) displayed = value; };
  hover.enter();
  receive('stale');
  assert.equal(displayed, 'initial');
  // The chart ref detaches on collapse; there may be no mouseleave.
  hover.reset();
  assert.equal(hover.leave(), null);
  assert.equal(shouldLoadSankey(running, { ...running, expanded: false }, false), true);
  receive('expanded result');
  assert.equal(displayed, 'expanded result');
});

test('gated effects clear hover and pending data before a later load', () => {
  for (const gated of [{ ...running, expanded: false }, hidden, paused]) {
    const hover = createSankeyHover();
    hover.enter();
    assert.equal(hover.receive('stale'), false);
    assert.equal(shouldLoadSankey(gated, running, false), false);
    // Mirrors the reset in the effect's early-return branch.
    hover.reset();
    assert.equal(hover.receive('fresh'), true);
    assert.equal(hover.leave(), null);
  }
});

test('pause and hide stop loads, while resume and visibility load immediately', () => {
  assert.equal(shouldLoadSankey(paused, running, false), false);
  assert.equal(shouldLoadSankey(hidden, running, false), false);
  assert.equal(shouldLoadSankey(running, paused, false), true);
  assert.equal(shouldLoadSankey(running, hidden, false), true);
  assert.equal(shouldLoadSankey(paused, { ...paused, visible: false }, false), true);
});

test('deliberate query changes and refresh work while paused but not hidden', () => {
  assert.equal(shouldLoadSankey(paused, paused, true), true);
  assert.equal(shouldLoadSankey({ ...paused, refresh: 1 }, paused, false), true);
  assert.equal(shouldLoadSankey(hidden, running, true), false);
  assert.equal(shouldLoadSankey({ ...hidden, refresh: 1 }, hidden, false), false);
  assert.equal(shouldLoadSankey({ ...paused, expanded: false }, paused, true), false);
  assert.equal(shouldLoadSankey(paused, { ...paused, expanded: false }, false), true);
  assert.equal(shouldLoadSankey(paused, null, true), true);
  // StrictMode may rerun an initial paused effect after its cleanup.
  assert.equal(shouldLoadSankey(paused, paused, false), true);
});

test('only visible, unpaused rolling ranges poll', () => {
  assert.equal(shouldPollSankey(false, true, false), true);
  assert.equal(shouldPollSankey(false, true, true), false);
  assert.equal(shouldPollSankey(true, true, false), false);
  assert.equal(shouldPollSankey(false, false, false), false);
});

test('rolling open-start custom ranges stay within the 367-day API cap', () => {
  const cap = 367 * 86400000;
  const now = cap + 10000;
  assert.deepEqual(sankeyRequestRange({ from_ms: 0, to_ms: cap }, false, false, true, now),
    { from_ms: 10000, to_ms: now });
  assert.deepEqual(sankeyRequestRange({ from_ms: 20000, to_ms: cap }, false, false, true, now),
    { from_ms: 20000, to_ms: now });
});

test('request ranges preserve fixed bounds, preset width and explicit custom starts', () => {
  const range = { from_ms: 100, to_ms: 200 };
  assert.deepEqual(sankeyRequestRange(range, true, false, true, 300), range);
  assert.deepEqual(sankeyRequestRange(range, false, true, false, 300), { from_ms: 200, to_ms: 300 });
  assert.deepEqual(sankeyRequestRange(range, false, false, false, 300), { from_ms: 100, to_ms: 300 });
});
