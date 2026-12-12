const fs = require('node:fs');
const assert = require('node:assert/strict');

(async () => {
  const src = fs.readFileSync('apps/xengine-monitor/web/astro.js', 'utf8');
  const astro = await import('data:text/javascript;base64,' + Buffer.from(src).toString('base64'));

  // 1. BigInt sample0 -> UTC ms precision above MAX_SAFE_INTEGER
  const bigBase = 9007199254740993n;
  const cat = {
    boards: [{ board_id: 1 }],
    raw_sample0_offsets: { '1': '320000000' },
    sky_time: {
      hardware_utc_qualified: false,
      boards: {
        '1': {
          anchor_raw_sample0: String(bigBase + 320000000n),
          anchor_utc_ns: '1796544000000000000'
        }
      }
    }
  };
  const t0 = astro.sample0ToUtcMs(String(bigBase + 320000000n), cat, null);
  assert.equal(t0.source, 'sky_time');
  assert.equal(t0.utcMs, 1796544001000);
  const ppsCatalog = {
    ...cat,
    sky_time: { ...cat.sky_time, source: 'system_pps' }
  };
  const shifted = { ...ppsCatalog, boards: [
    { board_id: 1, local_anchor_sample0: '640000000', common_anchor_sample0: '320000000' },
    { board_id: 130 },
  ] };
  assert.equal(astro.sample0ToUtcMs(String(bigBase), shifted, null).utcMs, t0.utcMs);
  assert.equal(astro.sample0ToUtcMs('0', { ...shifted, raw_sample0_offsets: {} }, null), null);
  const receiverGeometry = batch => ({ receiver: { time_anchor: {
    kind: 'relative', anchor_sample0: '0', batch_start_sample0: batch
  } } });
  const ppsAnchor = astro.sample0ToUtcMs('0', ppsCatalog, null).utcMs;
  assert.equal(astro.snapshotAnchorUtcMs(ppsCatalog, receiverGeometry('6400000000')), ppsAnchor);
  assert.equal(astro.snapshotAnchorUtcMs(ppsCatalog, receiverGeometry('12800000000')), ppsAnchor);
  assert.equal(astro.snapshotAnchorUtcMs(null, receiverGeometry('6400000000')), null);

  const sourceClock = { kind:'simulated', anchor_sample0:'0', anchor_tai_ns:'1796544037000000000' };
  assert.equal(astro.sample0ToUtcMs('1', {time_kind:'relative'}, {source:{time_anchor:sourceClock}}), null);
  assert.equal(astro.sample0ToUtcMs('1', {time_kind:'relative'}, {time:{kind:'simulated',utc:'2026-01-01T00:00:00Z'}}), null);

  // 2. Equatorial <-> Horizontal round-trip
  const lat = 40.0, lon = 116.0;
  const lst = 123.45;
  const hz = astro.equatorialToHorizontal(85.25, 22.5, lat, lst, null);
  const back = astro.enuToEquatorial(hz.enu, lat, lst);
  assert.ok(Math.abs(back.raDeg - 85.25) < 1e-9, 'RA round-trip');
  assert.ok(Math.abs(back.decDeg - 22.5) < 1e-9, 'Dec round-trip');
  assert.ok(Math.abs(Math.hypot(...hz.enu) - 1) < 1e-12, 'Unit ENU vector');

  // 3. UVW exact geometric delay identity: w === dot(b_enu, s_enu)
  for (const [dE, dN, dU] of [[50, -30, 12], [-18.5, 42.1, -3.7], [0, 100, 0]]) {
    for (const [testLat, ha, dec] of [[40, -35, 30], [-25, 60, -45], [0, 10, 80]]) {
      const s = astro.equatorialToHorizontal(0, dec, testLat, ha, null).enu; // since lst=ha, ra=0
      const uvw = astro.baselineToUVW(dE, dN, dU, testLat, ha, dec);
      const dotW = dE * s[0] + dN * s[1] + dU * s[2];
      assert.ok(Math.abs(uvw.w - dotW) < 1e-10, `w identity mismatch: ${uvw.w} vs ${dotW}`);
      assert.ok(Math.abs(Math.hypot(uvw.u, uvw.v, uvw.w) - Math.hypot(dE, dN, dU)) < 1e-10, 'baseline length invariant');
    }
  }

  // 4. Observation modes & Delay Center behavior
  const array = astro.PREVIEW_PRESETS.ring8.array;
  const site = array.origin;
  const nowMs = Date.UTC(2026, 11, 6, 8, 0, 0);
  const laterMs = nowMs + 2 * 3600000;
  const srcSpec = { frame: 'icrs', ra_deg: 180, dec_deg: 30 };

  assert.equal(astro.normalizeObservationMode({ compensation: 'tracking' }), 'tracking');
  assert.equal(astro.normalizeObservationMode({ compensation: 'tracking', qualification: { model_mode: 'snapshot' } }), 'snapshot');
  assert.equal(astro.normalizeObservationMode({ compensation: 'off', qualification: { model_mode: 'snapshot' } }), 'off');
  assert.equal(astro.normalizeObservationMode({ compensation: 'tracking', qualification_step: { variant: 'reverse_sign' } }), 'reverse_sign');
  assert.equal(astro.normalizeObservationMode({ observation_mode: 'fixed_azel' }), 'fixed_azel');
  assert.equal(astro.normalizeObservationMode({ compensation: 'fixed_azel', target: { frame: 'altaz', az_deg: 90, el_deg: 30 } }), 'fixed_azel');
  assert.equal(astro.normalizeObservationMode({ compensation: 'off', target: { frame: 'altaz', az_deg: 90, el_deg: 30 } }), 'off');
  assert.equal(astro.normalizeObservationMode({ compensation: 'custom', target: { frame: 'altaz', az_deg: 90, el_deg: 30 } }), 'custom');

  const dcOff = astro.resolveDelayCenter('off', { site, array, sourceSpec: srcSpec }, nowMs);
  assert.equal(dcOff.elDeg, 90);
  assert.ok(Math.abs(dcOff.enu[2] - 1) < 1e-12);

  const dcSnap0 = astro.resolveDelayCenter('snapshot', { site, array, sourceSpec: srcSpec, anchorUtcMs: nowMs }, nowMs);
  const dcSnap2 = astro.resolveDelayCenter('snapshot', { site, array, sourceSpec: srcSpec, anchorUtcMs: nowMs }, laterMs);
  assert.ok(astro.angularSeparationDeg(dcSnap0.enu, dcSnap2.enu) < 1e-9, 'snapshot stays frozen in ENU');
  assert.equal(astro.resolveDelayCenter('snapshot', { site, sourceSpec: srcSpec }, laterMs), null);
  const srcLater = astro.resolveDirectionSpec(srcSpec, site, laterMs);
  assert.ok(astro.angularSeparationDeg(dcSnap2.enu, srcLater.enu) > 20, 'source moves away from snapshot');

  const dcRev = astro.resolveDelayCenter('reverse_sign', { site, array, sourceSpec: srcSpec }, nowMs);
  const srcNow = astro.resolveDirectionSpec(srcSpec, site, nowMs);
  assert.ok(Math.abs(astro.wrap360(dcRev.azDeg - srcNow.azDeg) - 180) < 1e-9, 'reverse_sign flips azimuth by 180 deg');

  const dcFixed = astro.resolveDelayCenter('fixed_azel', { site, array, fixedAzDeg: 215, fixedElDeg: 45 }, nowMs);
  assert.ok(Math.abs(dcFixed.azDeg - 215) < 1e-9 && Math.abs(dcFixed.elDeg - 45) < 1e-9);

  const dcHubFixed = astro.resolveDelayCenter('fixed_azel', {
    site, array, delayCenterSpec: null, receiverSpec: { frame: 'altaz', az_deg: 90, el_deg: 30 }
  }, nowMs);
  assert.ok(Math.abs(dcHubFixed.azDeg - 90) < 1e-9 && Math.abs(dcHubFixed.elDeg - 30) < 1e-9);
  const refAnt = array.antennas.find(a => a.id === array.reference_antenna) || array.antennas[0];
  const fixedDelays = astro.computePerAntennaDelays(array, dcHubFixed, dcHubFixed, 10, 200e6, 'fixed_azel');
  const expectedEnu = astro.horizontalToEnu(90, 30);
  for (const ant of fixedDelays) {
    const b = [ant.enu[0] - refAnt.enu_m[0], ant.enu[1] - refAnt.enu_m[1], ant.enu[2] - refAnt.enu_m[2]];
    const expectedNs = astro.dot3(expectedEnu, b) / astro.C_MPS * 1e9;
    assert.ok(Math.abs(ant.delayNs - expectedNs) < 1e-9, `fixed_azel delay mismatch for ${ant.id}`);
  }

  // Manual planar wave fit recovers exact direction
  const trueDir = astro.horizontalToEnu(140, 55);
  const refPos = array.antennas[0].enu_m;
  const manualChannels = array.antennas.map(a => {
    const b = [a.enu_m[0] - refPos[0], a.enu_m[1] - refPos[1], a.enu_m[2] - refPos[2]];
    return { antenna: a.id, delay_ns: astro.dot3(trueDir, b) / astro.C_MPS * 1e9 };
  });
  const dcManual = astro.resolveDelayCenter('manual', { site, array, manualChannels }, nowMs);
  assert.ok(!dcManual.nonPlanar && astro.angularSeparationDeg(dcManual.enu, trueDir) < 1e-4, 'manual planar fit');

  // Non-planar manual delays flagged as nonPlanar
  const badManual = array.antennas.map((a, i) => ({ antenna: a.id, delay_ns: i === 2 ? 250 : 0 }));
  const dcBadManual = astro.resolveDelayCenter('manual', { site, array, manualChannels: badManual }, nowMs);
  assert.equal(dcBadManual.nonPlanar, true);

  // Unknown future mode graceful fallback
  const dcFuture = astro.resolveDelayCenter('future_beam_scan_v9', { site, array, receiverSpec: srcSpec }, nowMs);
  assert.ok(dcFuture.enu && astro.angularSeparationDeg(dcFuture.enu, srcNow.enu) < 1e-9);

  // 5. Trajectory, transit & UVW computation
  const track = astro.sampleTrajectory(t => astro.resolveDirectionSpec(srcSpec, site, t), nowMs, 2, 2, 15);
  assert.equal(track.length, 17);
  const tr = astro.predictTransitRiseSet(180, 30, lat, lon, nowMs);
  assert.ok(Math.abs(tr.maxElDeg - 80) < 1e-9);
  assert.equal(tr.circumpolar, false);

  const inputs = array.antennas.map((a, id) => ({ id, board_id: 1, board_input: id, antenna: a.id, polarization: 'X' }));
  const uvw = astro.computeUvwData(array, inputs, srcNow, site, nowMs, 200e6, [180e6, 220e6], 6, 0, 4);
  assert.equal(uvw.baselines.length, 28);
  assert.ok(uvw.focusBaseline && Math.abs(uvw.focusBaseline.lenM - 100) < 1e-3);
  assert.ok(uvw.mfsSegment && uvw.mfsSegment.uLamHi > 0 || uvw.mfsSegment.vLamHi !== uvw.mfsSegment.vLamLo);

  // 6. Fringe prediction, sinc smearing & single-point phase alignment against transit benchmark
  assert.equal(astro.sinc(0), 1);
  assert.ok(Math.abs(astro.sinc(Math.PI / 2) - 2 / Math.PI) < 1e-12);

  const transitMs = Date.parse('2026-12-06T09:53:12.618Z');
  const transitSource = { frame: 'icrs', ra_deg: 339.1907932494491, dec_deg: 29.856001845142664 };
  const beforeTransit = transitMs - 600000;
  const apparent = astro.resolveDirectionSpec(transitSource, site, beforeTransit);
  const predictedTransit = astro.predictTransitRiseSet(apparent.apparentRaDeg, apparent.apparentDecDeg, lat, lon, beforeTransit);
  assert.ok(Math.abs(predictedTransit.nextTransitMs - transitMs) < 1000);

  const pred = astro.computeFringePrediction({
    baselineEnu: [-100, 0, 0],
    freqHz: 220e6,
    analyticSense: -1,
    integrationSec: 0.1048576,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'snapshot',
    state: {
      sourceSpec: transitSource,
      delayCenterSpec: { frame: 'altaz', az_deg: 180, el_deg: 80 },
      anchorUtcMs: transitMs
    },
    t0UtcMs: transitMs,
    tMinS: -90,
    tMaxS: 90,
    numPoints: 361
  });
  // The panel shows target minus reference for the westward 0–8 baseline.
  assert.ok(Math.abs(pred.centerRateDegPerS + 1.66835768) < 0.015, `rate=${pred.centerRateDegPerS}`);
  assert.ok(Math.abs(pred.periodSec - 215.781) < 2.0, `period=${pred.periodSec}`);
  assert.ok(pred.maxSmearingLoss > 1e-7 && pred.maxSmearingLoss < 1e-6, `smear=${pred.maxSmearingLoss}`);

  const heldSamples = [
    ['2026-12-06T09:51:57.588Z', -158.4466790733074],
    ['2026-12-06T09:52:27.577Z', -108.32413728891746],
    ['2026-12-06T09:52:52.533Z', -66.7139733565793],
    ['2026-12-06T09:53:07.528Z', -41.70894808296428],
    ['2026-12-06T09:53:12.561Z', -33.25380442720944],
    ['2026-12-06T09:53:17.594Z', -25.019568529939644],
    ['2026-12-06T09:53:32.589Z', 0.12446167127480409],
    ['2026-12-06T09:53:57.545Z', 41.78199745598252],
    ['2026-12-06T09:54:27.534Z', 91.65574406228926]
  ].map(([utc, hubPhaseDeg], idx) => ({
    utcMs: Date.parse(utc),
    phaseDeg: -hubPhaseDeg,
    amp: 1.0,
    re: Math.cos((hubPhaseDeg * Math.PI) / 180),
    im: -Math.sin((hubPhaseDeg * Math.PI) / 180),
    sequence: idx + 1
  }));
  const aligned = astro.alignMeasuredFringeSamples(heldSamples, pred, { anchorIndex: 4, ampMode: 'norm' });
  assert.equal(aligned.alignedSamples.length, 9);
  assert.ok(aligned.maxResidualDeg < 0.35, `maxResidualDeg=${aligned.maxResidualDeg}`);

  // In tracking mode matching the source, residual delay rate is 0 and predicted fringe is flat
  const predTrack = astro.computeFringePrediction({
    baselineEnu: [-100, 0, 0],
    freqHz: 220e6,
    analyticSense: -1,
    integrationSec: 0.1048576,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'tracking',
    state: { sourceSpec: transitSource, delayCenterSpec: transitSource },
    t0UtcMs: transitMs,
    tMinS: -60,
    tMaxS: 60,
    numPoints: 61
  });
  assert.ok(Math.abs(predTrack.centerRateDegPerS) < 1e-6);
  const deltas = astro.alignMeasuredFringeSamples([
    { utcMs: transitMs, re: 2, im: 0, amp: 2, phaseDeg: 0 },
    { utcMs: transitMs + 1000, re: 0, im: 3, amp: 3, phaseDeg: 90 }
  ], predTrack).alignedSamples;
  assert.equal(deltas[0].residualDeg, 0);
  assert.equal(deltas[1].residualRe, -2);
  assert.equal(deltas[1].residualIm, 3);
  assert.equal(deltas[1].residualAmp, 1);
  assert.equal(deltas[1].residualDeg, 90);
  const slip = astro.alignMeasuredFringeSamples([0, 100, -160].map((phaseDeg, i) => ({
    utcMs: transitMs + i * 1000, amp: 2, phaseDeg
  })), predTrack);
  assert.equal(slip.alignedSamples[2].phaseDeg, 200);
  assert.equal(slip.alignedSamples[2].residualDeg, -160);
  assert.equal(slip.maxResidualDeg, 160);

  // Default analyticSense must be +1 (opposite sign to -1), matching independent_model.py / model.js
  const fixedState = { sourceSpec: transitSource, receiverSpec: { frame: 'altaz', az_deg: 180, el_deg: 80 } };
  const defaultSensePt = astro.evaluateFringePoint({
    baselineEnu: [-100, 0, 0],
    freqHz: 220e6,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'fixed_azel',
    state: fixedState
  }, transitMs);
  const posSensePt = astro.evaluateFringePoint({
    baselineEnu: [-100, 0, 0],
    freqHz: 220e6,
    analyticSense: 1,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'fixed_azel',
    state: fixedState
  }, transitMs);
  const negSensePt = astro.evaluateFringePoint({
    baselineEnu: [-100, 0, 0],
    freqHz: 220e6,
    analyticSense: -1,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'fixed_azel',
    state: fixedState
  }, transitMs);
  assert.ok(Math.abs(defaultSensePt.phaseDeg - posSensePt.phaseDeg) < 1e-9);
  assert.ok(Math.abs(defaultSensePt.rateDegPerS - posSensePt.rateDegPerS) < 1e-9);
  assert.ok(Math.abs(defaultSensePt.rateDegPerS + negSensePt.rateDegPerS) < 1e-9);

  // Separate sourceFreqHz and delay_only centerHz baseband compensation
  const srcFreqPt = astro.evaluateFringePoint({
    baselineEnu: [-100, 0, 0],
    freqHz: 342e6,
    sourceFreqHz: 220e6,
    analyticSense: 1,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'fixed_azel',
    state: fixedState
  }, transitMs);
  const expectedSrcFreqPhase = 360 * (220e6 * (srcFreqPt.tauSrcNs * 1e-9) - 342e6 * (srcFreqPt.tauDcNs * 1e-9));
  assert.ok(Math.abs(srcFreqPt.phaseDeg - expectedSrcFreqPhase) < 1e-6);

  const delayOnlyPt = astro.evaluateFringePoint({
    baselineEnu: [-100, 0, 0],
    freqHz: 219.96875e6,
    sourceFreqHz: 220e6,
    centerHz: 342e6,
    analyticSense: 1,
    site: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
    mode: 'delay_only',
    state: { sourceSpec: transitSource, delayCenterSpec: transitSource }
  }, transitMs);
  const bbHz = 219.96875e6 - 342e6;
  const expectedDelayOnlyPhase = 360 * (220e6 * (delayOnlyPt.tauSrcNs * 1e-9) - bbHz * (delayOnlyPt.tauDcNs * 1e-9));
  assert.ok(Math.abs(delayOnlyPt.phaseDeg - expectedDelayOnlyPhase) < 1e-6);

  console.log('PASS astro coordinates, precession, UVW identity, multi-mode delay center, trajectory, and fringe prediction tests');
})().catch(e => {
  console.error(e);
  process.exitCode = 1;
});
