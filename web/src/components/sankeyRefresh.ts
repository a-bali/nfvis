import type { Range } from '../api';

type RefreshState = { paused: boolean; visible: boolean; expanded: boolean; refresh: number };

// A detached chart cannot receive mouseleave. Discard its deferred result rather
// than letting a later chart inherit hover state from the old DOM element.
export function createSankeyHover<T>() {
  let hovering = false;
  let pending: T | null = null;
  return {
    enter() { hovering = true; },
    receive(value: T): boolean {
      if (hovering) { pending = value; return false; }
      pending = null;
      return true;
    },
    leave(): T | null {
      hovering = false;
      const value = pending;
      pending = null;
      return value;
    },
    reset() { hovering = false; pending = null; },
  };
}

// A pause stops work; query changes and explicit refreshes remain usable while
// paused. Visibility and expansion always gate requests.
export function shouldLoadSankey(current: RefreshState, previous: RefreshState | null, queryChanged: boolean) {
  const requested = !previous || previous.refresh !== current.refresh || !previous.expanded || !previous.visible || (previous.paused && !current.paused);
  return current.expanded && current.visible && !(current.paused && previous && !previous.paused && !queryChanged && !requested);
}

export function shouldPollSankey(paused: boolean, visible: boolean, fixedRange: boolean) {
  return !paused && visible && !fixedRange;
}

export function sankeyRequestRange(range: Range, fixedRange: boolean, rollingPreset: boolean, openStart: boolean, now: number): Range {
  if (fixedRange) return range;
  const from = rollingPreset ? now - (range.to_ms - range.from_ms)
    : openStart ? Math.max(range.from_ms, now - 367 * 86400000)
    : range.from_ms;
  return { from_ms: from, to_ms: now };
}
