// Offline contract for committed safety defaults (R29, 2026-11-27).
// Reads only committed files from the checkout. No network, credentials,
// services, databases, model loads or package installs are touched. In
// particular, the real .env file is deliberately never opened.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const readCommitted = (relative) =>
  readFileSync(join(ROOT, relative), { encoding: 'utf8' });

test('test script uses only the offline built-in node runner', () => {
  const pkg = JSON.parse(readCommitted('package.json'));
  assert.match(pkg.scripts.test, /^node --test\b/);
  assert.doesNotMatch(pkg.scripts.test, /\b(pnpm|npm|yarn|curl|wget|docker)\b/);
});

test('committed example keeps live trading and order submission disabled', () => {
  const example = readCommitted('.env.example');
  const values = new Map(
    example
      .split(/\r?\n/)
      .filter((line) => line && !line.startsWith('#') && line.includes('='))
      .map((line) => {
        const at = line.indexOf('=');
        return [line.slice(0, at).trim(), line.slice(at + 1).trim()];
      }),
  );
  for (const key of [
    'MODE',
    'LIVE_TRADING',
    'PAPER_TRADING',
    'REQUIRE_MANUAL_APPROVAL',
    'ALLOW_POLYMARKET_ORDER_SUBMISSION',
    'ALLOW_KALSHI_DEMO_ORDERS',
    'ALLOW_KALSHI_PROD_ORDERS',
    'ALLOW_LIVE_SETTLEMENT_REDEMPTION',
    'REQUIRE_RUNTIME_CONFIRMATION',
    'REQUIRE_APPROVED_MARKET_PAIR',
  ]) {
    assert.equal(values.has(key), true, `${key} missing from committed example`);
  }
  assert.equal(values.get('MODE'), 'mock');
  assert.equal(values.get('LIVE_TRADING'), 'false');
  assert.equal(values.get('PAPER_TRADING'), 'true');
  assert.equal(values.get('REQUIRE_MANUAL_APPROVAL'), 'true');
  assert.equal(values.get('ALLOW_POLYMARKET_AUTHENTICATED_READS'), 'false');
  assert.equal(values.get('ALLOW_POLYMARKET_ORDER_SUBMISSION'), 'false');
  assert.equal(values.get('ALLOW_KALSHI_PROD_ORDERS'), 'false');
  assert.equal(values.get('ALLOW_LIVE_SETTLEMENT_REDEMPTION'), 'false');
  assert.equal(values.get('REQUIRE_RUNTIME_CONFIRMATION'), 'true');
  assert.equal(values.get('REQUIRE_APPROVED_MARKET_PAIR'), 'true');
});

test('committed example contains no credential values', () => {
  const example = readCommitted('.env.example');
  const sensitive = /(KEY|SECRET|TOKEN|PASSWORD|PASSPHRASE|PRIVATE_KEY|PEM|FUNDER)\b/i;
  const populated = example
    .split(/\r?\n/)
    .filter((line) => line && !line.startsWith('#') && line.includes('='))
    .map((line) => {
      const at = line.indexOf('=');
      return [line.slice(0, at).trim(), line.slice(at + 1).trim()];
    })
    .filter(([key, value]) => sensitive.test(key) && value !== '');
  assert.deepEqual(populated, []);
});

test('committed README states the no-live-trading readiness boundary', () => {
  const readme = readCommitted('README.md');
  assert.match(readme, /Not ready for production or live trading/);
  assert.match(readme, /Paper trading is the default/);
  assert.match(readme, /Live trading remains blocked/);
});
