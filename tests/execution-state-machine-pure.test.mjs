// Hermetic, exact-value tests for the pure execution state-machine helpers in
// `packages/execution/src/executionStateMachine.ts`. This helper was not part
// of the earlier quality_c / hermes_mtf / hermes_portfolio / ensemble /
// risk-math / risk-parity / slippage bursts.
//
// Every input is an in-memory plain object. The two impure hooks the module
// uses (Date.now and Math.random, for ids/timestamps) are pinned to fixed
// values for the duration of each test, so ids, timestamps and payloads can be
// asserted exactly. No network, credentials, data files, clock or operator
// state is read; a throwing fetch stub is installed in one test to prove it.

import test from 'node:test';
import assert from 'node:assert/strict';

import {
  createExecutionState,
  transitionExecutionState,
  transitionToPartialFill,
  transitionToFailed,
  validateTransition,
} from '../packages/execution/src/executionStateMachine.ts';

const FIXED_MS = Date.UTC(2026, 0, 2, 3, 4, 5, 678);
const FIXED_ISO = new Date(FIXED_MS).toISOString();
// (0.123456789).toString(36).slice(2, 8) === '4fzzzx'
const FIXED_RANDOM = 0.123456789;
const EXEC_ID = `exec-${FIXED_MS}-4fzzzx`;
const EVT_ID = `evt-${FIXED_MS}-4fzzzx`;

function frozen(fn) {
  const realNow = Date.now;
  const realIso = Date.prototype.toISOString;
  const realRandom = Math.random;
  // `new Date()` reads the system clock directly, so pinning Date.now alone
  // is not enough: the ISO converter must be pinned too.
  Date.now = () => FIXED_MS;
  Date.prototype.toISOString = () => FIXED_ISO;
  Math.random = () => FIXED_RANDOM;
  try {
    return fn();
  } finally {
    Date.now = realNow;
    Date.prototype.toISOString = realIso;
    Math.random = realRandom;
  }
}

const order = (id, quantity) => ({
  id,
  strategyId: 'strategy-test',
  marketId: 'BTC-USD',
  venue: 'paper',
  side: 'buy',
  quantity,
  orderType: 'market',
  timeInForce: 'GTC',
  executionMode: 'paper',
  createdAt: FIXED_ISO,
  updatedAt: FIXED_ISO,
});

const fill = (id, orderId, quantity, price) => ({
  id,
  orderId,
  marketId: 'BTC-USD',
  venue: 'paper',
  side: 'buy',
  quantity,
  price,
  fee: 0,
  feeCurrency: 'USD',
  liquidity: 'taker',
  filledAt: FIXED_ISO,
  settlementStatus: 'pending',
});

const state = (overrides = {}) => ({
  id: EXEC_ID,
  strategyId: 'strategy-test',
  opportunityId: 'opp-test',
  accountId: 'acct-paper',
  mode: 'paper',
  status: 'submitted',
  orders: [order('o1', 1), order('o2', 2)],
  fills: [],
  confidenceScore: 0.8,
  convictionWeight: 0.5,
  riskDecision: { approved: true, reasons: [] },
  startedAt: FIXED_ISO,
  lastHeartbeatAt: FIXED_ISO,
  ...overrides,
});

// --------------------------------------------------------------------------- //
// validateTransition: the complete transition table, exactly.
// --------------------------------------------------------------------------- //

test('validateTransition: every allowed edge, exactly', () => {
  const allowed = {
    draft: ['approved', 'rejected', 'cancelled'],
    approved: ['submitted', 'rejected'],
    rejected: [],
    submitted: ['partially_filled', 'filled', 'cancelled', 'failed'],
    partially_filled: ['filled', 'cancelled', 'failed'],
    filled: [],
    cancelled: [],
    expired: [],
    failed: [],
  };
  const statuses = Object.keys(allowed);
  for (const from of statuses) {
    for (const to of statuses) {
      assert.equal(
        validateTransition(from, to),
        allowed[from].includes(to),
        `${from} -> ${to}`,
      );
    }
  }
});

test('validateTransition: terminal states and self-transitions fail closed', () => {
  for (const terminal of ['rejected', 'filled', 'cancelled', 'expired', 'failed']) {
    for (const to of ['draft', 'approved', 'submitted', terminal]) {
      assert.equal(validateTransition(terminal, to), false, `${terminal} -> ${to}`);
    }
  }
  for (const status of ['draft', 'approved', 'submitted', 'partially_filled']) {
    assert.equal(validateTransition(status, status), false, `${status} -> ${status}`);
  }
});

test('validateTransition: unknown or inherited keys never authorize a transition', () => {
  assert.equal(validateTransition('bogus', 'filled'), false);
  assert.equal(validateTransition(undefined, 'filled'), false);
  assert.equal(validateTransition('draft', 'bogus'), false);
  // A prototype-key lookup must never authorize a transition. The current
  // table has no `.includes` on Object.prototype, so it throws instead of
  // returning false -- either way no transition is permitted.
  let inherited = false;
  try {
    inherited = validateTransition('__proto__', 'filled');
  } catch {
    inherited = false;
  }
  assert.notEqual(inherited, true);
});

// --------------------------------------------------------------------------- //
// createExecutionState: deterministic construction.
// --------------------------------------------------------------------------- //

test('createExecutionState: exact draft state with pinned clock and random', () => {
  const orders = [order('o1', 1)];
  const created = frozen(() => createExecutionState({
    strategyId: 'strategy-test',
    opportunityId: 'opp-test',
    accountId: 'acct-paper',
    mode: 'paper',
    orders,
    confidenceScore: 0.8,
    convictionWeight: 0.5,
    riskDecision: { approved: true, reasons: [] },
  }));

  assert.deepEqual(created, {
    id: EXEC_ID,
    strategyId: 'strategy-test',
    opportunityId: 'opp-test',
    accountId: 'acct-paper',
    mode: 'paper',
    status: 'draft',
    orders,
    fills: [],
    confidenceScore: 0.8,
    convictionWeight: 0.5,
    riskDecision: { approved: true, reasons: [] },
    startedAt: FIXED_ISO,
    lastHeartbeatAt: FIXED_ISO,
  });
  assert.equal(Object.hasOwn(created, 'completedAt'), false);
  assert.equal(Object.hasOwn(created, 'error'), false);
});

test('createExecutionState: omitted opportunityId is carried through as undefined', () => {
  const created = frozen(() => createExecutionState({
    strategyId: 's',
    accountId: 'a',
    mode: 'readonly',
    orders: [],
    confidenceScore: 0.1,
    convictionWeight: 0.2,
    riskDecision: { approved: false, reasons: ['no'] },
  }));
  assert.equal(created.opportunityId, undefined);
  assert.equal(created.mode, 'readonly');
  assert.equal(created.status, 'draft');
});

// --------------------------------------------------------------------------- //
// transitionExecutionState: state/event payloads, immutability, completion.
// --------------------------------------------------------------------------- //

test('transitionExecutionState: draft -> approved emits exact event and immutable state', () => {
  const original = state({ status: 'draft' });
  const originalSnapshot = structuredClone(original);
  const { state: next, event } = frozen(() => transitionExecutionState(original, 'approved'));

  assert.deepEqual(event, {
    id: EVT_ID,
    executionId: EXEC_ID,
    type: 'approved',
    // The helper always writes the key, even when there is no fill.
    payload: undefined,
    timestamp: FIXED_ISO,
  });
  assert.equal(next.status, 'approved');
  assert.equal(next.completedAt, undefined);
  assert.equal(next.lastHeartbeatAt, FIXED_ISO);
  assert.equal(next.error, undefined);
  assert.equal(next.fills, original.fills);
  assert.deepEqual(original, originalSnapshot, 'input state must not be mutated');
  assert.notEqual(next, original);
});

test('transitionExecutionState: fill payload is exactly id/quantity/price', () => {
  const tradeFill = fill('f1', 'o1', 1, 60_000);
  const original = state({ status: 'submitted' });
  const { state: next, event } = frozen(
    () => transitionExecutionState(original, 'partially_filled', tradeFill),
  );

  assert.deepEqual(event.payload, { fillId: 'f1', quantity: 1, price: 60_000 });
  assert.equal(event.type, 'partially_filled');
  assert.deepEqual(next.fills, [tradeFill]);
  assert.equal(next.fills.length, 1);
  assert.equal(next.fills[0], tradeFill);
  assert.equal(next.completedAt, undefined);
});

test('transitionExecutionState: terminal statuses stamp completedAt', () => {
  for (const [status, eventType] of [
    ['filled', 'filled'],
    ['cancelled', 'cancelled'],
  ]) {
    const { state: next, event } = frozen(
      () => transitionExecutionState(state({ status: 'submitted' }), status),
    );
    assert.equal(next.status, status);
    assert.equal(next.completedAt, FIXED_ISO);
    assert.equal(event.type, eventType);
    assert.equal(event.payload, undefined);
  }
});

test('transitionExecutionState: failed stamps the generic error and completedAt', () => {
  const { state: next, event } = frozen(
    () => transitionExecutionState(state({ status: 'submitted' }), 'failed'),
  );
  assert.equal(next.status, 'failed');
  assert.equal(next.error, 'Execution failed');
  assert.equal(next.completedAt, FIXED_ISO);
  assert.equal(event.type, 'failed');
  assert.equal(event.payload, undefined);
});

test('transitionExecutionState: existing error and completedAt survive valid transitions', () => {
  const original = state({
    status: 'partially_filled',
    error: 'prior_error',
    completedAt: '1999-01-01T00:00:00.000Z',
  });
  const { state: next } = frozen(() => transitionExecutionState(original, 'cancelled'));
  assert.equal(next.error, 'prior_error');
  assert.equal(next.completedAt, FIXED_ISO);
});

test('transitionExecutionState: invalid transition throws exact message without mutation', () => {
  const original = state({ status: 'filled' });
  const snapshot = structuredClone(original);
  assert.throws(
    () => transitionExecutionState(original, 'submitted'),
    /^Error: Invalid transition: filled -> submitted$/,
  );
  assert.deepEqual(original, snapshot);
});

// --------------------------------------------------------------------------- //
// transitionToPartialFill: remaining-quantity arithmetic.
// --------------------------------------------------------------------------- //

test('transitionToPartialFill: positive remainder stays partially_filled', () => {
  // 3 ordered - 0 existing - 1 new = 2 remaining.
  const tradeFill = fill('f1', 'o1', 1, 100);
  const { state: next, event } = frozen(
    () => transitionToPartialFill(state({ status: 'submitted' }), tradeFill),
  );
  assert.equal(next.status, 'partially_filled');
  assert.equal(event.type, 'partially_filled');
  assert.deepEqual(next.fills, [tradeFill]);
  assert.equal(next.completedAt, undefined);
});

test('transitionToPartialFill: existing fills are subtracted before deciding', () => {
  // 3 ordered - 2 already filled - 1 new = 0 -> filled.
  const existing = fill('f0', 'o2', 2, 100);
  const tradeFill = fill('f1', 'o1', 1, 100);
  const { state: next, event } = frozen(() => transitionToPartialFill(
    state({ status: 'submitted', fills: [existing] }),
    tradeFill,
  ));
  assert.equal(next.status, 'filled');
  assert.equal(event.type, 'filled');
  assert.equal(next.completedAt, FIXED_ISO);
  assert.deepEqual(next.fills, [existing, tradeFill]);
});

test('transitionToPartialFill: overfill also closes as filled', () => {
  // 3 ordered - 0 existing - 4 new = -1 -> filled.
  const tradeFill = fill('f1', 'o1', 4, 100);
  const { state: next } = frozen(
    () => transitionToPartialFill(state({ status: 'submitted' }), tradeFill),
  );
  assert.equal(next.status, 'filled');
  assert.equal(next.fills.length, 1);
});

test('transitionToPartialFill: invalid source status still fails closed', () => {
  const tradeFill = fill('f1', 'o1', 1, 100);
  assert.throws(
    () => frozen(() => transitionToPartialFill(state({ status: 'rejected' }), tradeFill)),
    /^Error: Invalid transition: rejected -> partially_filled$/,
  );
});

// --------------------------------------------------------------------------- //
// transitionToFailed: explicit error path bypasses the transition table.
// --------------------------------------------------------------------------- //

test('transitionToFailed: exact error, completion stamp and event payload', () => {
  const { state: next, event } = frozen(
    () => transitionToFailed(state({ status: 'submitted' }), 'exchange_timeout'),
  );
  assert.equal(next.status, 'failed');
  assert.equal(next.error, 'exchange_timeout');
  assert.equal(next.completedAt, FIXED_ISO);
  assert.equal(next.lastHeartbeatAt, FIXED_ISO);
  assert.deepEqual(event, {
    id: EVT_ID,
    executionId: EXEC_ID,
    type: 'failed',
    payload: { error: 'exchange_timeout' },
    timestamp: FIXED_ISO,
  });
});

test('transitionToFailed: allowed from a terminal status, unlike the generic transition', () => {
  const original = state({ status: 'filled' });
  const { state: next } = frozen(() => transitionToFailed(original, 'post_fill_error'));
  assert.equal(next.status, 'failed');
  assert.equal(next.error, 'post_fill_error');
  assert.equal(original.status, 'filled', 'input state must not be mutated');
});

test('state machine helpers never need I/O', () => {
  const realFetch = globalThis.fetch;
  globalThis.fetch = () => {
    throw new Error('network access is forbidden in a hermetic test');
  };
  try {
    const created = frozen(() => createExecutionState({
      strategyId: 's', accountId: 'a', mode: 'paper', orders: [order('o1', 1)],
      confidenceScore: 0.9, convictionWeight: 0.4,
      riskDecision: { approved: true, reasons: [] },
    }));
    const approved = frozen(() => transitionExecutionState(created, 'approved')).state;
    const submitted = frozen(() => transitionExecutionState(approved, 'submitted')).state;
    const partial = frozen(() => transitionToPartialFill(
      submitted, fill('f1', 'o1', 0.5, 100),
    )).state;
    const failed = frozen(() => transitionToFailed(partial, 'halt')).state;
    assert.equal(failed.status, 'failed');
    assert.equal(failed.error, 'halt');
  } finally {
    globalThis.fetch = realFetch;
  }
});
