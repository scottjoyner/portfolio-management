#!/usr/bin/env node
// Temporary wrapper to run the audit framework with different fold counts.
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));

import { CANDIDATES, DEFAULT_POLICY, runAudit } from './run-signal-existence-audit.mjs';
import { DEFAULT_COST_MODEL, generateWalkForwardSplits } from './run-decision-classifier-replay.mjs';

const candlesPath = 'data/sentiment_harness/candles/BTC-USD-60m.jsonl';
const rowsRaw = readFileSync(candlesPath, 'utf8').trim().split('\n').filter(Boolean);
const rows = rowsRaw.map(line => {
  const r = JSON.parse(line);
  return { ...r, symbol: 'BTC-USD' };
});
console.log(`Loaded ${rows.length} rows from ${candlesPath}`);

const trainSize = 400;
const purgeSize = 1;
const embargoSize = 1;

function runForConfig(name, targetFoldCount) {
  // Derive testSize to approximate target fold count
  const available = rows.length - trainSize - purgeSize - embargoSize;
  const testSize = Math.max(1, Math.floor(available / targetFoldCount));
  const folds = generateWalkForwardSplits(rows.length, {
    trainSize, testSize, purgeSize, embargoSize, expanding: true, stepSize: testSize,
  });
  const actualFolds = folds.length;

  const costFreeOptions = {
    lookbackBars: 24, horizonBars: 1, granularityMinutes: 60, notionalUsd: 1000,
    costModel: { takerFeeRate: 0, makerFeeRate: 0, spreadMultiplier: 0 },
    policy: DEFAULT_POLICY,
  };
  const realisticOptions = {
    lookbackBars: 24, horizonBars: 1, granularityMinutes: 60, notionalUsd: 1000,
    costModel: { ...DEFAULT_COST_MODEL, spreadMultiplier: 1 },
    policy: DEFAULT_POLICY,
  };

  const costFreeAudit = runAudit({ rows, folds, options: costFreeOptions });
  const realisticAudit = runAudit({ rows, folds, options: realisticOptions });

  const signals = costFreeAudit.results.filter(r => r.kind !== 'control');
  const winners = signals.filter(r => r.significance.passed);
  const meanBrier = signals.length ? signals.reduce((sum, r) => sum + (r.brierScore ?? 0), 0) / signals.length : null;
  const meanDirAcc = signals.length ? signals.reduce((sum, r) => sum + (r.directionalAccuracy ?? 0), 0) / signals.length : null;
  const meanEconomics = signals.length ? signals.reduce((sum, r) => sum + (r.meanNetReturnUsd ?? 0), 0) / signals.length : null;

  return {
    config: name,
    targetFolds: targetFoldCount,
    actualFolds,
    trainSize,
    testSize,
    controlsPassed: costFreeAudit.controlsPassed,
    significantCandidates: winners.length,
    significantIds: winners.map(r => r.id),
    directionalAccuracy: meanDirAcc,
    meanBrierScore: meanBrier,
    meanEconomicsUsd: meanEconomics,
    totalCandidates: CANDIDATES.length,
    controlsStatus: costFreeAudit.controlsPassed ? 'PASS' : 'FAIL',
    verdict: winners.length === 0 ? 'no edge' : 'SIGNIFICANT',
    auditResults: costFreeAudit.results,
  };
}

const results = [];
for (const [label, target] of [['3-fold', 3], ['5-fold', 5], ['6-fold', 6]]) {
  results.push(runForConfig(label, target));
}

const outDir = join('scripts', 'experiments', 'kfold_stability');
mkdirSync(outDir, { recursive: true });
writeFileSync(join(outDir, 'kfold_stability_raw.json'), JSON.stringify({ results, datasetLength: rows.length, generatedAt: new Date().toISOString() }, null, 2) + '\n');

console.log('\n=== K-FOLD STABILITY SUMMARY ===');
for (const r of results) {
  console.log(`\nConfig: ${r.config} (target=${r.targetFolds}, actual=${r.actualFolds}, testSize=${r.testSize})`);
  console.log(`  Controls: ${r.controlsStatus}`);
  console.log(`  Significant candidates: ${r.significantCandidates} / ${r.totalCandidates}`);
  console.log(`  Significant IDs: ${r.significantIds.join(', ') || 'none'}`);
  console.log(`  Directional accuracy: ${r.directionalAccuracy != null ? r.directionalAccuracy.toFixed(4) : 'n/a'}`);
  console.log(`  Mean Brier score: ${r.meanBrierScore != null ? r.meanBrierScore.toFixed(4) : 'n/a'}`);
  console.log(`  Mean economics USD: ${r.meanEconomicsUsd != null ? r.meanEconomicsUsd.toFixed(2) : 'n/a'}`);
  console.log(`  Verdict: ${r.verdict}`);
}
