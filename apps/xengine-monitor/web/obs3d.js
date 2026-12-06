import { finite, formatCompact, niceTicks, colormapRGBA } from './model.js';
import { DEG, RAD, dot3, norm3, clamp, wrap180 } from './astro.js';
import { colors } from './plots.js';

export const FRINGE_PHASE_LIMIT_DEG = 180;

function prepareCanvas(canvas, minW = 240, minH = 180) {
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  const w = Math.max(minW, canvas.clientWidth || minW);
  const h = Math.max(minH, canvas.clientHeight || minH);
  const targetW = Math.round(w * dpr);
  const targetH = Math.round(h * dpr);
  if (canvas.width !== targetW || canvas.height !== targetH) {
    canvas.width = targetW;
    canvas.height = targetH;
  }
  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return { ctx, w, h };
}

function cross3(a, b) {
  return [
    a[1] * b[2] - a[2] * b[1],
    a[2] * b[0] - a[0] * b[2],
    a[0] * b[1] - a[1] * b[0]
  ];
}

function wColormap(normVal) {
  // Diverging cool-cyan (#3b82f6 -> #54d8cf) through neutral (#cbd5e1) to warm-amber (#f0bf7a -> #ff7b89)
  const t = clamp(normVal, -1, 1);
  if (t < 0) {
    const u = -t;
    return `rgb(${Math.round(180 - 96 * u)},${Math.round(205 + 11 * u)},${Math.round(224 - 17 * u)})`;
  }
  return `rgb(${Math.round(180 + 75 * t)},${Math.round(205 - 70 * t)},${Math.round(224 - 110 * t)})`;
}

export class Observation3DScene {
  constructor(canvas, onChange = null) {
    this.canvas = canvas;
    this.onChange = onChange;
    this.yawDeg = -38;
    this.pitchDeg = 28;
    this.zoom = 1.0;
    this.panX = 0;
    this.panY = 0;
    this.hitTargets = [];
    this.drag = null;
    if (canvas) this.attachEvents();
  }

  resetView() {
    this.yawDeg = -38;
    this.pitchDeg = 28;
    this.zoom = 1.0;
    this.panX = 0;
    this.panY = 0;
    this.onChange?.();
  }

  setPreset(preset, followDir = null) {
    this.panX = 0;
    this.panY = 0;
    if (preset === 'top') {
      this.yawDeg = 0;
      this.pitchDeg = 88;
      this.zoom = 1.1;
    } else if (preset === 'side') {
      this.yawDeg = 0;
      this.pitchDeg = 6;
      this.zoom = 1.02;
    } else if (preset === 'follow' && followDir) {
      this.yawDeg = followDir.azDeg - 180;
      this.pitchDeg = clamp(Math.max(12, followDir.elDeg * 0.65), 8, 78);
      this.zoom = 1.08;
    } else {
      this.yawDeg = -38;
      this.pitchDeg = 28;
      this.zoom = 1.0;
    }
    this.onChange?.();
  }

  attachEvents() {
    const el = this.canvas;
    el.onpointerdown = e => {
      if (e.button !== 0 && e.button !== 2) return;
      el.setPointerCapture(e.pointerId);
      this.drag = {
        id: e.pointerId,
        x: e.clientX,
        y: e.clientY,
        pan: e.shiftKey || e.button === 2,
        yaw: this.yawDeg,
        pitch: this.pitchDeg,
        panX: this.panX,
        panY: this.panY
      };
    };
    el.onpointermove = e => {
      if (!this.drag || this.drag.id !== e.pointerId) return;
      const dx = e.clientX - this.drag.x;
      const dy = e.clientY - this.drag.y;
      if (this.drag.pan) {
        this.panX = clamp(this.drag.panX + dx, -300, 300);
        this.panY = clamp(this.drag.panY + dy, -300, 300);
      } else {
        this.yawDeg = this.drag.yaw + dx * 0.45;
        this.pitchDeg = clamp(this.drag.pitch + dy * 0.4, -25, 89);
      }
      this.onChange?.();
    };
    el.onpointerup = el.onpointercancel = e => {
      if (this.drag?.id === e.pointerId) {
        try { el.releasePointerCapture(e.pointerId); } catch {}
        this.drag = null;
      }
    };
    el.oncontextmenu = e => e.preventDefault();
    el.ondblclick = () => this.resetView();
    el.addEventListener('wheel', e => {
      e.preventDefault();
      const factor = Math.exp(-e.deltaY * 0.0012);
      this.zoom = clamp(this.zoom * factor, 0.55, 3.6);
      this.onChange?.();
    }, { passive: false });
  }

  projectFactory(w, h) {
    const yaw = this.yawDeg * DEG;
    const pitch = this.pitchDeg * DEG;
    const cosY = Math.cos(yaw), sinY = Math.sin(yaw);
    const cosP = Math.cos(pitch), sinP = Math.sin(pitch);
    const scale = Math.min(w, h) * 0.37 * this.zoom;
    const cx = w * 0.5 + this.panX;
    const cy = h * 0.58 + this.panY;
    const camDist = 4.2;

    return p => {
      // p = [E, N, U]
      const x1 = p[0] * cosY - p[1] * sinY;
      const y1 = p[0] * sinY + p[1] * cosY;
      const z1 = p[2];
      // Pitch around screen X: y_cam = depth into screen, z_cam = screen up
      const depth = y1 * cosP - z1 * sinP;
      const up = y1 * sinP + z1 * cosP;
      const persp = camDist / Math.max(0.8, camDist - depth * 0.42);
      return {
        x: cx + x1 * scale * persp,
        y: cy - up * scale * persp,
        depth,
        persp
      };
    };
  }

  hitTest(clientX, clientY) {
    const rect = this.canvas.getBoundingClientRect();
    const x = clientX - rect.left;
    const y = clientY - rect.top;
    let best = null;
    let bestDist = 18;
    for (const item of this.hitTargets) {
      const d = Math.hypot(item.x - x, item.y - y);
      if (d < bestDist) {
        bestDist = d;
        best = item;
      }
    }
    return best;
  }

  render(scene) {
    const { ctx, w, h } = prepareCanvas(this.canvas, 300, 260);
    this.hitTargets = [];
    const proj = this.projectFactory(w, h);

    // Subtle atmospheric backdrop
    const bg = ctx.createRadialGradient(w * 0.5, h * 0.48, 20, w * 0.5, h * 0.52, Math.max(w, h) * 0.72);
    bg.addColorStop(0, '#0f1b29');
    bg.addColorStop(1, '#070c12');
    ctx.fillStyle = bg;
    ctx.fillRect(0, 0, w, h);

    const domeR = 1.0;
    const arrayR = 0.54;
    const array = scene.array;
    const antennas = array?.antennas || [];
    const maxAntR = antennas.reduce((m, a) => Math.max(m, Math.hypot(a.enu_m[0], a.enu_m[1], a.enu_m[2])), 0);
    const antScale = maxAntR > 0 ? arrayR / maxAntR : 0.01;
    const toSceneAnt = enu => [enu[0] * antScale, enu[1] * antScale, enu[2] * antScale];

    // Helper: draw 3D polyline with optional depth-based alpha
    const drawCurve3D = (pts, strokeStyle, lineWidth = 1.5, dash = []) => {
      if (pts.length < 2) return;
      ctx.save();
      ctx.strokeStyle = strokeStyle;
      ctx.lineWidth = lineWidth;
      ctx.setLineDash(dash);
      ctx.beginPath();
      let started = false;
      for (const p of pts) {
        const s = proj(p);
        if (!started) { ctx.moveTo(s.x, s.y); started = true; }
        else ctx.lineTo(s.x, s.y);
      }
      ctx.stroke();
      ctx.restore();
    };

    // 1. Horizon disc & Celestial Dome Grid
    const horizonPts = [];
    for (let a = 0; a <= 360; a += 6) {
      const r = a * DEG;
      horizonPts.push([domeR * Math.sin(r), domeR * Math.cos(r), 0]);
    }
    ctx.save();
    ctx.beginPath();
    horizonPts.forEach((p, idx) => {
      const s = proj(p);
      if (idx === 0) ctx.moveTo(s.x, s.y);
      else ctx.lineTo(s.x, s.y);
    });
    ctx.fillStyle = 'rgba(18, 32, 48, 0.34)';
    ctx.fill();
    ctx.strokeStyle = 'rgba(84, 216, 207, 0.25)';
    ctx.lineWidth = 1.2;
    ctx.stroke();
    ctx.restore();

    // Elevation rings (30, 60 deg)
    for (const elDeg of [30, 60]) {
      const c = Math.cos(elDeg * DEG) * domeR;
      const z = Math.sin(elDeg * DEG) * domeR;
      const ring = [];
      for (let a = 0; a <= 360; a += 8) {
        const r = a * DEG;
        ring.push([c * Math.sin(r), c * Math.cos(r), z]);
      }
      drawCurve3D(ring, 'rgba(147, 167, 186, 0.14)', 1, [3, 4]);
    }

    // Meridian (N-S) and Prime Vertical (E-W) arcs
    const meridian = [], prime = [];
    for (let el = 0; el <= 180; el += 5) {
      const r = el * DEG;
      meridian.push([0, Math.cos(r) * domeR, Math.sin(r) * domeR]);
      prime.push([Math.cos(r) * domeR, 0, Math.sin(r) * domeR]);
    }
    drawCurve3D(meridian, 'rgba(147, 167, 186, 0.16)', 1);
    drawCurve3D(prime, 'rgba(147, 167, 186, 0.16)', 1);

    // Compass labels on horizon
    ctx.save();
    ctx.font = '600 11px ui-monospace, monospace';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    for (const [label, pt, color] of [
      ['N 北', [0, domeR * 1.07, 0], '#8bd7f5'],
      ['E 东', [domeR * 1.07, 0, 0], '#93a7ba'],
      ['S 南', [0, -domeR * 1.07, 0], '#93a7ba'],
      ['W 西', [-domeR * 1.07, 0, 0], '#93a7ba'],
      ['Z 天顶', [0, 0, domeR * 1.06], '#7fe4dc']
    ]) {
      const s = proj(pt);
      ctx.fillStyle = color;
      ctx.fillText(label, s.x, s.y);
    }
    ctx.restore();

    // 2. Ground ENU array rings & axes
    const refRingM = maxAntR > 0 ? Math.max(10, Math.round(maxAntR / 10) * 10) : 50;
    for (const frac of [0.5, 1.0]) {
      const rr = arrayR * frac;
      const gRing = [];
      for (let a = 0; a <= 360; a += 10) {
        const r = a * DEG;
        gRing.push([rr * Math.sin(r), rr * Math.cos(r), 0]);
      }
      drawCurve3D(gRing, frac === 1 ? 'rgba(84, 216, 207, 0.20)' : 'rgba(147, 167, 186, 0.12)', 1);
      const labelPos = proj([rr * 0.72, -rr * 0.7, 0]);
      ctx.fillStyle = 'rgba(147, 167, 186, 0.7)';
      ctx.font = '10px ui-monospace, monospace';
      ctx.fillText(`${Math.round(refRingM * frac)}m`, labelPos.x, labelPos.y);
    }
    drawCurve3D([[-arrayR * 1.08, 0, 0], [arrayR * 1.08, 0, 0]], 'rgba(147, 167, 186, 0.22)', 1);
    drawCurve3D([[0, -arrayR * 1.08, 0], [0, arrayR * 1.08, 0]], 'rgba(147, 167, 186, 0.22)', 1);
    drawCurve3D([[0, 0, 0], [0, 0, domeR]], 'rgba(84, 216, 207, 0.14)', 1, [2, 4]);

    // 3. Below-horizon trajectories (optional)
    const drawTrajectory = (pts, color, isDelayCenter = false) => {
      if (!pts?.length) return;
      const splitSegments = (predicate) => {
        const segs = [];
        let cur = [];
        for (const pt of pts) {
          if (predicate(pt)) {
            cur.push(pt);
          } else if (cur.length) {
            segs.push(cur);
            cur = [];
          }
        }
        if (cur.length) segs.push(cur);
        return segs;
      };

      if (scene.showBelowHorizon) {
        for (const seg of splitSegments(p => !p.aboveHorizon)) {
          drawCurve3D(seg.map(p => [p.enu[0] * domeR, p.enu[1] * domeR, p.enu[2] * domeR]),
            isDelayCenter ? 'rgba(84, 216, 207, 0.22)' : 'rgba(240, 191, 122, 0.2)', 1.1, [2, 4]);
        }
      }

      // Past above horizon (solid muted)
      for (const seg of splitSegments(p => p.aboveHorizon && p.offsetMin <= 0)) {
        drawCurve3D(seg.map(p => [p.enu[0] * domeR, p.enu[1] * domeR, p.enu[2] * domeR]),
          color, isDelayCenter ? 1.6 : 1.5);
      }
      // Future above horizon (brighter dashed + direction arrow + hour ticks)
      for (const seg of splitSegments(p => p.aboveHorizon && p.offsetMin >= 0)) {
        drawCurve3D(seg.map(p => [p.enu[0] * domeR, p.enu[1] * domeR, p.enu[2] * domeR]),
          color, isDelayCenter ? 2.0 : 2.2, [6, 4]);
      }

      // Direction arrows & hour ticks on future trajectory
      ctx.save();
      ctx.font = '10px ui-monospace, monospace';
      for (let i = 1; i < pts.length; i++) {
        const p = pts[i];
        if (!p.aboveHorizon) continue;
        if (p.offsetMin > 0 && p.offsetMin % 60 === 0) {
          const s = proj([p.enu[0] * domeR, p.enu[1] * domeR, p.enu[2] * domeR]);
          ctx.fillStyle = color;
          ctx.beginPath();
          ctx.arc(s.x, s.y, 2.5, 0, Math.PI * 2);
          ctx.fill();
          if (!isDelayCenter || scene.separationDeg > 2) {
            ctx.fillText(`+${p.offsetMin / 60}h`, s.x + 5, s.y - 4);
          }
          // Arrowhead along curve
          const prev = pts[i - 1];
          const sPrev = proj([prev.enu[0] * domeR, prev.enu[1] * domeR, prev.enu[2] * domeR]);
          const ang = Math.atan2(s.y - sPrev.y, s.x - sPrev.x);
          ctx.beginPath();
          ctx.moveTo(s.x, s.y);
          ctx.lineTo(s.x - 6 * Math.cos(ang - 0.45), s.y - 6 * Math.sin(ang - 0.45));
          ctx.lineTo(s.x - 6 * Math.cos(ang + 0.45), s.y - 6 * Math.sin(ang + 0.45));
          ctx.closePath();
          ctx.fill();
        }
      }
      ctx.restore();
    };

    const dcColor = scene.mode === 'reverse_sign' ? '#ff7b89' : '#54d8cf';
    drawTrajectory(scene.sourceTrack, 'rgba(240, 191, 122, 0.88)', false);
    if (!scene.delayCenter?.nonPlanar) {
      drawTrajectory(scene.delayTrack, dcColor, true);
    }

    // 4. Wavefront plane passing through reference antenna (perpendicular to Delay Center)
    const refId = array?.reference_antenna || antennas[0]?.id;
    const refAnt = antennas.find(a => a.id === refId) || antennas[0];
    const refScene = refAnt ? toSceneAnt(refAnt.enu_m) : [0, 0, 0];
    const dcEnu = scene.delayCenter?.enu;
    if (scene.showWavefront && dcEnu) {
      const sVec = norm3(dcEnu);
      const upRef = Math.abs(sVec[2]) < 0.9 ? [0, 0, 1] : [1, 0, 0];
      const uAxis = norm3(cross3(upRef, sVec));
      const vAxis = norm3(cross3(sVec, uAxis));
      const half = arrayR * 1.08;

      const corners = [
        [-1, -1], [1, -1], [1, 1], [-1, 1]
      ].map(([cu, cv]) => [
        refScene[0] + half * (cu * uAxis[0] + cv * vAxis[0]),
        refScene[1] + half * (cu * uAxis[1] + cv * vAxis[1]),
        refScene[2] + half * (cu * uAxis[2] + cv * vAxis[2])
      ]);

      ctx.save();
      ctx.beginPath();
      corners.forEach((p, idx) => {
        const sp = proj(p);
        if (idx === 0) ctx.moveTo(sp.x, sp.y);
        else ctx.lineTo(sp.x, sp.y);
      });
      ctx.closePath();
      ctx.fillStyle = scene.mode === 'reverse_sign' ? 'rgba(255, 123, 137, 0.08)' : 'rgba(84, 216, 207, 0.09)';
      ctx.fill();
      ctx.strokeStyle = scene.mode === 'reverse_sign' ? 'rgba(255, 123, 137, 0.36)' : 'rgba(84, 216, 207, 0.35)';
      ctx.lineWidth = 1;
      ctx.stroke();

      // Subtle wavefront grid lines
      for (const frac of [-0.5, 0, 0.5]) {
        drawCurve3D([
          [refScene[0] + half * (-uAxis[0] + frac * vAxis[0]), refScene[1] + half * (-uAxis[1] + frac * vAxis[1]), refScene[2] + half * (-uAxis[2] + frac * vAxis[2])],
          [refScene[0] + half * (uAxis[0] + frac * vAxis[0]), refScene[1] + half * (uAxis[1] + frac * vAxis[1]), refScene[2] + half * (uAxis[2] + frac * vAxis[2])]
        ], 'rgba(84, 216, 207, 0.12)', 1);
        drawCurve3D([
          [refScene[0] + half * (frac * uAxis[0] - vAxis[0]), refScene[1] + half * (frac * uAxis[1] - vAxis[1]), refScene[2] + half * (frac * uAxis[2] - vAxis[2])],
          [refScene[0] + half * (frac * uAxis[0] + vAxis[0]), refScene[1] + half * (frac * uAxis[1] + vAxis[1]), refScene[2] + half * (frac * uAxis[2] + vAxis[2])]
        ], 'rgba(84, 216, 207, 0.12)', 1);
      }
      ctx.restore();
    }

    // 5. Antennas, perpendicular delay drops to wavefront, and focused baseline
    const inputMap = new Map();
    if (Array.isArray(scene.inputs)) {
      for (const inp of scene.inputs) {
        if (!inputMap.has(inp.antenna)) inputMap.set(inp.antenna, inp);
      }
    }
    const delayMap = new Map((scene.antennaDelays || []).map(d => [d.id, d]));

    // Focused baseline highlight
    const focusAntA = scene.inputs?.[scene.focusRefInput]?.antenna || refId;
    const focusAntB = scene.inputs?.[scene.focusTargetInput]?.antenna;
    const antAObj = antennas.find(a => a.id === focusAntA);
    const antBObj = antennas.find(a => a.id === focusAntB);
    if (antAObj && antBObj && antAObj.id !== antBObj.id) {
      drawCurve3D([toSceneAnt(antAObj.enu_m), toSceneAnt(antBObj.enu_m)], '#ffffff', 2.4);
      drawCurve3D([toSceneAnt(antAObj.enu_m), toSceneAnt(antBObj.enu_m)], '#54d8cf', 1.4);
    }

    // Sort antennas back-to-front by projected depth
    const antDraws = antennas.map((ant, idx) => {
      const pos3 = toSceneAnt(ant.enu_m);
      const sp = proj(pos3);
      return { ant, idx, pos3, sp };
    }).sort((a, b) => a.sp.depth - b.sp.depth);

    for (const { ant, idx, pos3, sp } of antDraws) {
      const inp = inputMap.get(ant.id);
      const delayInfo = delayMap.get(ant.id);
      const boardIdx = inp ? (scene.boardOrder?.get(inp.board_id) ?? (inp.board_id % colors.length)) : (idx % colors.length);
      const color = colors[boardIdx % colors.length];
      const isRef = ant.id === refId;
      const isFocus = ant.id === focusAntA || ant.id === focusAntB;

      // Delay stem to wavefront (or vertical stem for manual non-planar)
      if (scene.showWavefront && delayInfo) {
        if (dcEnu) {
          const sVec = norm3(dcEnu);
          const dRel = [pos3[0] - refScene[0], pos3[1] - refScene[1], pos3[2] - refScene[2]];
          const projDist = dot3(dRel, sVec);
          const foot = [pos3[0] - projDist * sVec[0], pos3[1] - projDist * sVec[1], pos3[2] - projDist * sVec[2]];
          const fsp = proj(foot);
          ctx.save();
          ctx.strokeStyle = delayInfo.delayNs >= 0 ? 'rgba(84, 216, 207, 0.65)' : 'rgba(240, 191, 122, 0.65)';
          ctx.lineWidth = isFocus ? 2 : 1.2;
          ctx.beginPath();
          ctx.moveTo(sp.x, sp.y);
          ctx.lineTo(fsp.x, fsp.y);
          ctx.stroke();
          ctx.fillStyle = ctx.strokeStyle;
          ctx.beginPath();
          ctx.arc(fsp.x, fsp.y, 2, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
        } else if (scene.mode === 'manual' && finite(delayInfo.delayNs)) {
          const stemH = clamp(delayInfo.delayNs / 200, -0.35, 0.35);
          const top = proj([pos3[0], pos3[1], pos3[2] + stemH]);
          ctx.save();
          ctx.strokeStyle = stemH >= 0 ? '#54d8cf' : '#f0bf7a';
          ctx.lineWidth = 2.2;
          ctx.beginPath();
          ctx.moveTo(sp.x, sp.y);
          ctx.lineTo(top.x, top.y);
          ctx.stroke();
          ctx.restore();
        }
      }

      // Antenna dot
      ctx.save();
      if (isRef) {
        ctx.strokeStyle = '#54d8cf';
        ctx.lineWidth = 1.6;
        ctx.beginPath();
        ctx.arc(sp.x, sp.y, 7.5, 0, Math.PI * 2);
        ctx.stroke();
      } else if (isFocus) {
        ctx.strokeStyle = '#f0bf7a';
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.arc(sp.x, sp.y, 6.5, 0, Math.PI * 2);
        ctx.stroke();
      }
      ctx.fillStyle = color;
      ctx.beginPath();
      ctx.arc(sp.x, sp.y, isRef || isFocus ? 4.2 : 3.2, 0, Math.PI * 2);
      ctx.fill();
      if (scene.showLabels && (antennas.length <= 32 || isRef || isFocus || idx % 4 === 0)) {
        ctx.fillStyle = isRef ? '#a9fff7' : '#d3e1ee';
        ctx.font = (isRef ? '700 ' : '') + '10.5px ui-monospace, monospace';
        ctx.fillText(ant.id, sp.x + 6, sp.y - 5);
      }
      ctx.restore();

      this.hitTargets.push({
        kind: 'antenna',
        x: sp.x,
        y: sp.y,
        ant,
        input: inp,
        delayInfo,
        isRef
      });
    }

    // 6. Angular separation arc between Source & Delay Center
    const srcDir = scene.sourceDir;
    const dcDir = scene.delayCenter;
    if (srcDir?.enu && dcDir?.enu && scene.separationDeg > 0.15) {
      const arcPts = [];
      for (let k = 0; k <= 24; k++) {
        const t = k / 24;
        const v = norm3([
          srcDir.enu[0] * (1 - t) + dcDir.enu[0] * t,
          srcDir.enu[1] * (1 - t) + dcDir.enu[1] * t,
          srcDir.enu[2] * (1 - t) + dcDir.enu[2] * t
        ]);
        arcPts.push([v[0] * domeR, v[1] * domeR, v[2] * domeR]);
      }
      drawCurve3D(arcPts, 'rgba(255, 123, 137, 0.78)', 1.8, [3, 3]);
      const mid = proj(arcPts[12]);
      ctx.save();
      ctx.fillStyle = '#ffb5be';
      ctx.font = '600 11px ui-monospace, monospace';
      ctx.fillText(`Δθ ${scene.separationDeg.toFixed(1)}°`, mid.x + 6, mid.y - 6);
      ctx.restore();
    }

    // 7. Source ray & beacon
    if (srcDir?.enu) {
      const p3 = [srcDir.enu[0] * domeR, srcDir.enu[1] * domeR, srcDir.enu[2] * domeR];
      const h3 = [srcDir.enu[0] * domeR, srcDir.enu[1] * domeR, 0];
      drawCurve3D([[0, 0, 0], p3], srcDir.aboveHorizon ? 'rgba(240, 191, 122, 0.8)' : 'rgba(240, 191, 122, 0.25)', 1.8);
      drawCurve3D([p3, h3], 'rgba(240, 191, 122, 0.28)', 1, [2, 3]);

      const sp = proj(p3);
      ctx.save();
      const glow = ctx.createRadialGradient(sp.x, sp.y, 1, sp.x, sp.y, 14);
      glow.addColorStop(0, srcDir.aboveHorizon ? 'rgba(240, 191, 122, 0.95)' : 'rgba(240, 191, 122, 0.35)');
      glow.addColorStop(1, 'rgba(240, 191, 122, 0)');
      ctx.fillStyle = glow;
      ctx.beginPath();
      ctx.arc(sp.x, sp.y, 14, 0, Math.PI * 2);
      ctx.fill();

      ctx.fillStyle = srcDir.aboveHorizon ? '#ffd796' : '#8a6d43';
      ctx.strokeStyle = '#070c12';
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.arc(sp.x, sp.y, 5.5, 0, Math.PI * 2);
      ctx.fill();
      ctx.stroke();

      ctx.fillStyle = '#ffe1b5';
      ctx.font = '600 11px system-ui, sans-serif';
      ctx.fillText('源 Source', sp.x + 10, sp.y - 8);
      ctx.restore();
      this.hitTargets.push({ kind: 'source', x: sp.x, y: sp.y, dir: srcDir });
    }

    // 8. Delay Center ray & reticle
    if (dcDir?.enu) {
      const p3 = [dcDir.enu[0] * domeR, dcDir.enu[1] * domeR, dcDir.enu[2] * domeR];
      drawCurve3D([[0, 0, 0], p3], dcColor, 2.0, scene.mode === 'delay_only' ? [5, 3] : []);
      const sp = proj(p3);
      ctx.save();
      ctx.strokeStyle = dcColor;
      ctx.lineWidth = 2;
      // Diamond + crosshair reticle
      ctx.beginPath();
      ctx.moveTo(sp.x, sp.y - 9);
      ctx.lineTo(sp.x + 9, sp.y);
      ctx.lineTo(sp.x, sp.y + 9);
      ctx.lineTo(sp.x - 9, sp.y);
      ctx.closePath();
      ctx.stroke();

      if (scene.mode === 'tracking' && scene.separationDeg < 0.25) {
        ctx.beginPath();
        ctx.arc(sp.x, sp.y, 13, 0, Math.PI * 2);
        ctx.strokeStyle = 'rgba(84, 216, 207, 0.55)';
        ctx.lineWidth = 1.2;
        ctx.stroke();
      }

      ctx.fillStyle = dcColor;
      ctx.font = '600 11px system-ui, sans-serif';
      const labelY = srcDir?.enu && scene.separationDeg < 4 ? sp.y + 16 : sp.y - 12;
      ctx.fillText('Delay Center', sp.x + 11, labelY);
      ctx.restore();
      this.hitTargets.push({ kind: 'delayCenter', x: sp.x, y: sp.y, dir: dcDir, mode: scene.mode });
    }

    // 9. On-canvas legend & hints
    ctx.save();
    ctx.font = '11px system-ui, sans-serif';
    const items = [
      { color: '#f0bf7a', text: '源与预测轨迹' },
      { color: dcColor, text: 'Delay Center' },
      { color: '#ffffff', text: '聚焦基线' }
    ];
    let lx = 12;
    for (const item of items) {
      ctx.fillStyle = item.color;
      ctx.fillRect(lx, 12, 10, 3);
      ctx.fillStyle = '#c4d6e6';
      ctx.fillText(item.text, lx + 14, 17);
      lx += ctx.measureText(item.text).width + 28;
    }
    ctx.fillStyle = 'rgba(147, 167, 186, 0.65)';
    ctx.textAlign = 'right';
    ctx.font = '10.5px system-ui, sans-serif';
    ctx.fillText('拖拽旋转 · 滚轮缩放 · Shift+拖拽平移 · 双击重置', w - 10, h - 10);
    ctx.restore();
  }
}

export function drawUvwPlane(canvas, uvwData, options = {}) {
  const { ctx, w, h } = prepareCanvas(canvas, 280, 220);
  const unit = options.unit === 'm' ? 'm' : 'λ';
  const colorBy = options.colorBy || 'w';
  const showMfs = Boolean(options.showMfs);
  const coherenceMap = options.coherenceMap || null;

  ctx.fillStyle = '#09111a';
  ctx.fillRect(0, 0, w, h);

  const baselines = uvwData?.baselines || [];
  if (!baselines.length) {
    ctx.fillStyle = '#93a7ba';
    ctx.font = '12.5px system-ui, sans-serif';
    ctx.textAlign = 'center';
    ctx.fillText('当前无足够阵元或有效指向生成 UVW 覆盖', w / 2, h / 2);
    canvas._uvwHits = [];
    return;
  }

  const pad = { l: 54, r: 22, t: 24, b: 36 };
  const plotW = Math.max(80, w - pad.l - pad.r);
  const plotH = Math.max(80, h - pad.t - pad.b);
  const side = Math.min(plotW, plotH);
  const cx = pad.l + plotW * 0.5;
  const cy = pad.t + plotH * 0.5;

  const maxRaw = unit === 'λ' ? uvwData.maxUvLam : uvwData.maxUvM;
  const span = Math.max(1e-3, maxRaw * 1.15);
  const pxPerUnit = (side * 0.5) / span;
  const toScreen = (u, v) => ({ x: cx + u * pxPerUnit, y: cy - v * pxPerUnit });

  // Axes & concentric UV rings
  const ticks = niceTicks(-span, span, 5);
  ctx.save();
  ctx.strokeStyle = 'rgba(34, 51, 70, 0.85)';
  ctx.lineWidth = 1;
  ctx.strokeRect(cx - side / 2, cy - side / 2, side, side);

  for (const frac of [0.33, 0.67, 1.0]) {
    ctx.beginPath();
    ctx.arc(cx, cy, (side * 0.5) * frac, 0, Math.PI * 2);
    ctx.strokeStyle = 'rgba(147, 167, 186, 0.14)';
    ctx.stroke();
  }
  ctx.strokeStyle = 'rgba(147, 167, 186, 0.25)';
  ctx.beginPath();
  ctx.moveTo(cx - side / 2, cy); ctx.lineTo(cx + side / 2, cy);
  ctx.moveTo(cx, cy - side / 2); ctx.lineTo(cx, cy + side / 2);
  ctx.stroke();

  ctx.fillStyle = '#93a7ba';
  ctx.font = '10.5px ui-monospace, monospace';
  ctx.textAlign = 'center';
  for (const t of ticks) {
    if (Math.abs(t) > span * 0.98) continue;
    const sx = cx + t * pxPerUnit;
    const sy = cy - t * pxPerUnit;
    ctx.fillText(formatCompact(t, 3), sx, cy + side / 2 + 13);
    ctx.textAlign = 'right';
    ctx.fillText(formatCompact(t, 3), cx - side / 2 - 6, sy + 3);
    ctx.textAlign = 'center';
  }
  ctx.fillStyle = '#cbd5e1';
  ctx.fillText(`U (${unit})  [东向基线分量]`, cx, h - 6);
  ctx.save();
  ctx.translate(14, cy);
  ctx.rotate(-Math.PI / 2);
  ctx.fillText(`V (${unit})  [北向投影分量]`, 0, 0);
  ctx.restore();

  // Clip inside square UV plot
  ctx.beginPath();
  ctx.rect(cx - side / 2, cy - side / 2, side, side);
  ctx.clip();

  // Predicted tracks (and conjugates)
  for (const tr of uvwData.tracks || []) {
    const drawHalf = (sign, pastOnly) => {
      ctx.beginPath();
      let started = false;
      for (const pt of tr.points) {
        if (pastOnly !== pt.isPast) { started = false; continue; }
        const u = sign * (unit === 'λ' ? pt.uLam : pt.u);
        const v = sign * (unit === 'λ' ? pt.vLam : pt.v);
        const s = toScreen(u, v);
        if (!started) { ctx.moveTo(s.x, s.y); started = true; }
        else ctx.lineTo(s.x, s.y);
      }
      ctx.strokeStyle = tr.isFocus
        ? (pastOnly ? 'rgba(240, 191, 122, 0.55)' : 'rgba(84, 216, 207, 0.85)')
        : (tr.sameBoard ? 'rgba(84, 216, 207, 0.22)' : 'rgba(240, 191, 122, 0.18)');
      ctx.lineWidth = tr.isFocus ? 1.8 : 1;
      ctx.setLineDash(pastOnly ? [] : [4, 3]);
      ctx.stroke();
      ctx.setLineDash([]);
    };
    drawHalf(1, true);
    drawHalf(1, false);
    drawHalf(-1, true);
    drawHalf(-1, false);
  }

  // MFS bandwidth radial segment on focused baseline
  if (showMfs && unit === 'λ' && uvwData.mfsSegment) {
    const seg = uvwData.mfsSegment;
    for (const sign of [1, -1]) {
      const a = toScreen(sign * seg.uLamLo, sign * seg.vLamLo);
      const b = toScreen(sign * seg.uLamHi, sign * seg.vLamHi);
      ctx.strokeStyle = '#ff7b89';
      ctx.lineWidth = 3.2;
      ctx.beginPath();
      ctx.moveTo(a.x, a.y);
      ctx.lineTo(b.x, b.y);
      ctx.stroke();
    }
  }

  // Instantaneous UV points
  const maxW = Math.max(1e-3, ...baselines.map(b => Math.abs(b.w)));
  const hits = [];
  for (const b of baselines) {
    const uVal = unit === 'λ' ? b.uLam : b.u;
    const vVal = unit === 'λ' ? b.vLam : b.v;
    let fill = '#54d8cf';
    if (colorBy === 'w') {
      fill = wColormap(b.w / maxW);
    } else if (colorBy === 'board') {
      fill = b.sameBoard ? '#54d8cf' : '#f0bf7a';
    } else if (colorBy === 'coherence') {
      const coh = coherenceMap?.get(b.key) ?? null;
      if (finite(coh)) {
        const [r, g, bl] = colormapRGBA(clamp(coh, 0, 1), 'viridis');
        fill = `rgb(${r},${g},${bl})`;
      } else {
        fill = '#526273';
      }
    }

    for (const sign of [1, -1]) {
      const s = toScreen(sign * uVal, sign * vVal);
      if (b.isFocus) {
        ctx.strokeStyle = '#ffffff';
        ctx.lineWidth = 1.6;
        ctx.beginPath();
        ctx.arc(s.x, s.y, 6.2, 0, Math.PI * 2);
        ctx.stroke();
      }
      ctx.fillStyle = fill;
      ctx.beginPath();
      ctx.arc(s.x, s.y, b.isFocus ? 3.8 : 2.8, 0, Math.PI * 2);
      ctx.fill();
      hits.push({ x: s.x, y: s.y, baseline: b, conjugate: sign < 0 });
    }
  }
  ctx.restore();

  // Top-right concise metrics inside canvas
  const angResArcmin = uvwData.maxUvLam > 0 ? (RAD * 60 / uvwData.maxUvLam) : null;
  ctx.save();
  ctx.fillStyle = '#93a7ba';
  ctx.font = '10.5px ui-monospace, monospace';
  ctx.textAlign = 'right';
  ctx.fillText(
    `共 ${baselines.length} 条基线${angResArcmin ? ` · 角分辨 ~${angResArcmin.toFixed(1)}′` : ''}`,
    w - 10,
    15
  );
  ctx.restore();
  canvas._uvwHits = hits;
}

export function drawWDelayProfile(canvas, antennaDelays, focusTrack, options = {}) {
  const { ctx, w, h } = prepareCanvas(canvas, 280, 220);
  ctx.fillStyle = '#09111a';
  ctx.fillRect(0, 0, w, h);

  const delays = antennaDelays || [];
  if (!delays.length) {
    ctx.fillStyle = '#93a7ba';
    ctx.font = '12.5px system-ui, sans-serif';
    ctx.textAlign = 'center';
    ctx.fillText('暂无天线几何时延数据', w / 2, h / 2);
    canvas._uvwHits = [];
    return;
  }

  // Split vertically: Top = per-antenna delay bars (ns), Bottom = focused baseline W(t)/c forecast
  const midY = Math.round(h * 0.5);
  const padL = 52, padR = 16;
  const topBox = { x: padL, y: 24, w: w - padL - padR, h: Math.max(55, midY - 36) };
  const botBox = { x: padL, y: midY + 24, w: w - padL - padR, h: Math.max(55, h - midY - 46) };

  // --- Top: Per-antenna delay bar chart ---
  const maxAbsNs = Math.max(1, ...delays.map(d => Math.abs(d.delayNs || 0)));
  const zeroY = topBox.y + topBox.h * 0.5;
  ctx.save();
  ctx.fillStyle = '#d3e1ee';
  ctx.font = '600 11px system-ui, sans-serif';
  ctx.fillText('各阵元相对参考天线几何时延 τ (ns)', topBox.x, 15);
  ctx.strokeStyle = 'rgba(147, 167, 186, 0.35)';
  ctx.beginPath();
  ctx.moveTo(topBox.x, zeroY);
  ctx.lineTo(topBox.x + topBox.w, zeroY);
  ctx.stroke();

  ctx.fillStyle = '#93a7ba';
  ctx.font = '10px ui-monospace, monospace';
  ctx.textAlign = 'right';
  ctx.fillText(`+${maxAbsNs.toFixed(1)}`, topBox.x - 5, topBox.y + 7);
  ctx.fillText('0', topBox.x - 5, zeroY + 3);
  ctx.fillText(`-${maxAbsNs.toFixed(1)}`, topBox.x - 5, topBox.y + topBox.h);

  const barStep = topBox.w / Math.max(1, delays.length);
  const barW = Math.max(3, Math.min(26, barStep * 0.65));
  const hits = [];
  delays.forEach((d, idx) => {
    const bx = topBox.x + (idx + 0.5) * barStep - barW * 0.5;
    const bh = (d.delayNs / maxAbsNs) * (topBox.h * 0.46);
    const by = bh >= 0 ? zeroY - bh : zeroY;
    const isSel = d.id === options.focusRefAnt || d.id === options.focusTargetAnt;
    ctx.fillStyle = d.isReference ? '#ffffff' : isSel ? '#f0bf7a' : (d.delayNs >= 0 ? '#54d8cf' : '#54a0ff');
    ctx.fillRect(bx, by, barW, Math.max(2, Math.abs(bh)));
    if (delays.length <= 24 || idx % Math.ceil(delays.length / 16) === 0) {
      ctx.fillStyle = isSel ? '#ffe1b5' : '#93a7ba';
      ctx.textAlign = 'center';
      ctx.fillText(d.id, bx + barW / 2, topBox.y + topBox.h + 11);
    }
    hits.push({ x: bx + barW / 2, y: by, delayItem: d });
  });
  ctx.restore();

  // --- Bottom: W(t)/c curve for focused baseline ---
  ctx.save();
  ctx.fillStyle = '#d3e1ee';
  ctx.font = '600 11px system-ui, sans-serif';
  ctx.fillText(`聚焦基线 W/c 预测曲线 (${focusTrack?.key || '—'})`, botBox.x, midY + 15);
  ctx.strokeStyle = 'rgba(34, 51, 70, 0.9)';
  ctx.strokeRect(botBox.x, botBox.y, botBox.w, botBox.h);

  const pts = focusTrack?.points || [];
  if (pts.length >= 2) {
    const maxTrackNs = Math.max(1, ...pts.map(p => Math.abs(p.delayNs)));
    const t0 = pts[0].tMs, t1 = pts[pts.length - 1].tMs;
    const toPt = p => ({
      x: botBox.x + ((p.tMs - t0) / Math.max(1, t1 - t0)) * botBox.w,
      y: botBox.y + botBox.h * 0.5 - (p.delayNs / maxTrackNs) * (botBox.h * 0.44)
    });
    const bZero = botBox.y + botBox.h * 0.5;
    ctx.strokeStyle = 'rgba(147, 167, 186, 0.25)';
    ctx.beginPath();
    ctx.moveTo(botBox.x, bZero);
    ctx.lineTo(botBox.x + botBox.w, bZero);
    ctx.stroke();

    ctx.strokeStyle = '#54d8cf';
    ctx.lineWidth = 2;
    ctx.beginPath();
    pts.forEach((p, idx) => {
      const s = toPt(p);
      if (idx === 0) ctx.moveTo(s.x, s.y);
      else ctx.lineTo(s.x, s.y);
    });
    ctx.stroke();

    // Current time marker at center
    const curX = botBox.x + botBox.w * 0.5;
    ctx.strokeStyle = '#f0bf7a';
    ctx.setLineDash([3, 3]);
    ctx.beginPath();
    ctx.moveTo(curX, botBox.y);
    ctx.lineTo(curX, botBox.y + botBox.h);
    ctx.stroke();
    ctx.setLineDash([]);

    ctx.fillStyle = '#93a7ba';
    ctx.font = '10px ui-monospace, monospace';
    ctx.textAlign = 'right';
    ctx.fillText(`+${maxTrackNs.toFixed(1)}`, botBox.x - 5, botBox.y + 7);
    ctx.fillText(`-${maxTrackNs.toFixed(1)}`, botBox.x - 5, botBox.y + botBox.h);
    const spanH = ((t1 - t0) / 3600000).toFixed(1);
    ctx.textAlign = 'left';
    ctx.fillText(`-${(Number(spanH) / 2).toFixed(1)}h`, botBox.x, botBox.y + botBox.h + 12);
    ctx.textAlign = 'center';
    ctx.fillStyle = '#f0bf7a';
    ctx.fillText('当前时刻 t', curX, botBox.y + botBox.h + 12);
    ctx.textAlign = 'right';
    ctx.fillStyle = '#93a7ba';
    ctx.fillText(`+${(Number(spanH) / 2).toFixed(1)}h`, botBox.x + botBox.w, botBox.y + botBox.h + 12);
  }
  ctx.restore();
  canvas._uvwHits = hits;
}

/**
 * Draw 3-panel fringe prediction vs. live measured comparison chart:
 * Panel 0: Signed Fringe Re(V) & Im(V)
 * Panel 1: Correlation Amplitude |V| (including sinc smearing)
 * Panel 2: Wrapped phase or phase difference (deg)
 */
export function drawFringeComparison(canvas, data, options = {}) {
  const { ctx, w, h } = prepareCanvas(canvas, 320, 400);
  ctx.fillStyle = '#09111a';
  ctx.fillRect(0, 0, w, h);

  const predPts = data?.alignedPrediction || [];
  const measPts = data?.alignedSamples || [];
  const showResidual = options.showResidual;
  if (predPts.length < 2 || (showResidual && !measPts.length)) {
    ctx.fillStyle = '#93a7ba';
    ctx.font = '12.5px system-ui, sans-serif';
    ctx.textAlign = 'center';
    ctx.fillText(showResidual ? '等待实测点计算差值…' : '等待基线与频率信息以计算条纹预测…', w / 2, h / 2);
    canvas._fringeLayout = null;
    return null;
  }

  const xMin = finite(options.xRange?.[0]) ? options.xRange[0] : predPts[0].tS;
  const xMax = finite(options.xRange?.[1])
    ? Math.max(xMin + 1e-3, options.xRange[1])
    : predPts[predPts.length - 1].tS;

  const padL = 62;
  const padR = 16;
  const padT = 8;
  const padB = 34;
  const headerH = 16;
  const gap = 12;
  const plotW = Math.max(80, w - padL - padR);
  const availPlotH = Math.max(150, h - padT - padB - (headerH + gap) * 3 + gap);
  const panelPlotH = Math.floor(availPlotH / 3);
  const panels = [
    { id: 'signed', title: showResidual ? '复相关差值 ΔRe / ΔIm' : plotW < 340 ? '条纹 Re(V)/Im(V)' : '有符号条纹 Re(V) / Im(V)', headerTop: padT + 11, top: padT + headerH, height: panelPlotH },
    {
      id: 'amp',
      title: showResidual ? '幅度差值 Δ|V|' : options.ampMode === 'coherence' ? '归一化幅度 |V|/V₀' : (plotW < 340 ? '幅度 |V| (含 sinc)' : '相关幅度 |V| (含 sinc 积分衰减)'),
      headerTop: padT + headerH + panelPlotH + gap + 11,
      top: padT + headerH * 2 + panelPlotH + gap,
      height: panelPlotH
    },
    {
      id: 'phase',
      title: showResidual ? '相位差值 ΔΦ (°)' : '相位 (°)',
      headerTop: padT + (headerH + panelPlotH + gap) * 2 + 11,
      top: padT + headerH * 3 + (panelPlotH + gap) * 2,
      height: availPlotH - panelPlotH * 2
    }
  ];

  const xToPx = tS => padL + ((tS - xMin) / Math.max(1e-6, xMax - xMin)) * plotW;
  const inX = tS => tS >= xMin - (xMax - xMin) * 0.05 && tS <= xMax + (xMax - xMin) * 0.05;
  const xTicks = niceTicks(xMin, xMax, w < 520 ? 5 : 8);
  const realOf = m => showResidual ? m.residualRe : m.re;
  const imagOf = m => showResidual ? m.residualIm : m.im;
  const ampOf = m => showResidual ? m.residualAmp : m.amp;
  const phaseOf = m => showResidual ? m.residualDeg : m.phaseDeg;

  const computePanelRange = panelId => {
    const custom = options.yRanges?.[panelId];
    if (Array.isArray(custom) && finite(custom[0]) && finite(custom[1]) && custom[1] > custom[0]) {
      return [custom[0], custom[1]];
    }
    if (panelId === 'phase') return [-FRINGE_PHASE_LIMIT_DEG, FRINGE_PHASE_LIMIT_DEG];
    let lo = Infinity;
    let hi = -Infinity;
    const push = v => {
      if (!finite(v)) return;
      if (v < lo) lo = v;
      if (v > hi) hi = v;
    };
    if (!showResidual) {
      for (const p of predPts) {
        if (!inX(p.tS)) continue;
        if (panelId === 'signed') { push(p.re); push(p.im); }
        else push(p.amp);
      }
    }
    for (const m of measPts) {
      if (!inX(m.tS)) continue;
      if (panelId === 'signed') { push(realOf(m)); push(imagOf(m)); }
      else push(ampOf(m));
    }
    if (showResidual) {
      const extent = finite(lo) && finite(hi) ? Math.max(Math.abs(lo), Math.abs(hi), 1e-6) * 1.15 : 1e-6;
      return [-extent, extent];
    }
    if (!finite(lo) || !finite(hi)) {
      return [0, 1];
    }
    if (panelId === 'signed') {
      const absMax = Math.max(Math.abs(lo), Math.abs(hi), 1e-6) * 1.15;
      return [-absMax, absMax];
    }
    const top = Math.max(hi * 1.16, 1e-6);
    const bot = lo > top * 0.72 ? lo * 0.85 : 0;
    return [bot, top];
  };

  for (const panel of panels) {
    const phasePanel = panel.id === 'phase';
    const [yMin, yMax] = computePanelRange(panel.id);
    panel.yMin = yMin;
    panel.yMax = yMax;
    const yToPx = v => panel.top + panel.height - ((v - yMin) / Math.max(1e-12, yMax - yMin)) * panel.height;

    // Frame & grid
    ctx.save();
    ctx.fillStyle = '#070e16';
    ctx.fillRect(padL, panel.top, plotW, panel.height);
    ctx.strokeStyle = 'rgba(34, 51, 70, 0.9)';
    ctx.lineWidth = 1;
    ctx.strokeRect(padL, panel.top, plotW, panel.height);

    // X gridlines
    ctx.strokeStyle = 'rgba(147, 167, 186, 0.12)';
    for (const xt of xTicks) {
      const px = xToPx(xt);
      if (px < padL + 1 || px > padL + plotW - 1) continue;
      ctx.beginPath();
      ctx.moveTo(px, panel.top);
      ctx.lineTo(px, panel.top + panel.height);
      ctx.stroke();
    }

    // Y gridlines + labels
    const fullPhaseRange = phasePanel && yMin === -FRINGE_PHASE_LIMIT_DEG && yMax === FRINGE_PHASE_LIMIT_DEG;
    const yTicks = fullPhaseRange ? [-180, -90, 0, 90, 180] : niceTicks(yMin, yMax, 4);
    const tickStep = yTicks[1] - yTicks[0];
    const phaseDigits = tickStep > 0 ? Math.max(0, Math.ceil(-Math.log10(tickStep))) : 0;
    ctx.font = '10px ui-monospace, monospace';
    ctx.textAlign = 'right';
    for (const yt of yTicks) {
      const py = yToPx(yt);
      if (!fullPhaseRange && (py < panel.top + 3 || py > panel.top + panel.height - 3)) continue;
      ctx.strokeStyle = Math.abs(yt) < 1e-9 ? 'rgba(147, 167, 186, 0.34)' : 'rgba(147, 167, 186, 0.12)';
      ctx.beginPath();
      ctx.moveTo(padL, py);
      ctx.lineTo(padL + plotW, py);
      ctx.stroke();
      ctx.fillStyle = '#93a7ba';
      const label = phasePanel ? `${yt.toFixed(phaseDigits)}°` : formatCompact(yt, 3);
      ctx.fillText(label, padL - 6, Math.min(py + 3, panel.top + panel.height));
    }

    // Clip to panel area for data curves & scatter
    ctx.save();
    ctx.beginPath();
    ctx.rect(padL + 0.5, panel.top + 0.5, plotW - 1, panel.height - 1);
    ctx.clip();

    // t = 0 anchor/transit dashed marker
    if (0 >= xMin && 0 <= xMax) {
      const zX = xToPx(0);
      ctx.strokeStyle = 'rgba(240, 191, 122, 0.45)';
      ctx.setLineDash([4, 4]);
      ctx.beginPath();
      ctx.moveTo(zX, panel.top);
      ctx.lineTo(zX, panel.top + panel.height);
      ctx.stroke();
      ctx.setLineDash([]);
    }

    const strokeSeries = (points, getter, color, width, dash = []) => {
      ctx.strokeStyle = color;
      ctx.lineWidth = width;
      ctx.setLineDash(dash);
      ctx.beginPath();
      let previousValue;
      let previousDisplay;
      for (const p of points) {
        if (!inX(p.tS)) continue;
        const val = getter(p);
        if (!finite(val)) continue;
        const display = phasePanel ? wrap180(val) : val;
        const sx = xToPx(p.tS);
        const sy = yToPx(display);
        const crossesBoundary = phasePanel
          && (Math.abs(display - previousDisplay) > 180 || Math.abs(val - previousValue) > 180);
        if (previousValue === undefined || crossesBoundary) ctx.moveTo(sx, sy);
        else ctx.lineTo(sx, sy);
        previousValue = val;
        previousDisplay = display;
      }
      ctx.stroke();
      ctx.setLineDash([]);
    };

    if (!showResidual) {
      if (panel.id === 'signed') {
        strokeSeries(predPts, p => p.re, '#54d8cf', 1.9);
        strokeSeries(predPts, p => p.im, '#6aa8ff', 1.6, [5, 3]);
      } else {
        strokeSeries(predPts, phasePanel ? p => p.phaseDeg : p => p.amp, '#54d8cf', 2.0);
      }
    }

    if (phasePanel && measPts.length >= 2) {
      strokeSeries(measPts, phaseOf, 'rgba(240, 191, 122, 0.35)', 1);
    }

    for (const m of measPts) {
      if (m.tS < xMin || m.tS > xMax) continue;
      const sx = xToPx(m.tS);
      if (panel.id === 'signed') {
        const pyRe = yToPx(realOf(m));
        const pyIm = yToPx(imagOf(m));
        ctx.fillStyle = m.isAnchor ? '#ffffff' : '#f0bf7a';
        ctx.strokeStyle = '#070e16';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.arc(sx, pyRe, m.isAnchor ? 4.4 : 3.1, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();

        // Im(V) diamond marker
        ctx.strokeStyle = '#ff7b89';
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        const rD = m.isAnchor ? 4.4 : 3.2;
        ctx.moveTo(sx, pyIm - rD);
        ctx.lineTo(sx + rD, pyIm);
        ctx.lineTo(sx, pyIm + rD);
        ctx.lineTo(sx - rD, pyIm);
        ctx.closePath();
        ctx.stroke();
      } else {
        const py = yToPx(phasePanel ? wrap180(phaseOf(m)) : ampOf(m));
        if (m.isAnchor) {
          ctx.fillStyle = '#ff7b89';
          ctx.strokeStyle = '#ffffff';
          ctx.lineWidth = 1.4;
          ctx.beginPath();
          ctx.moveTo(sx, py - 5.2);
          ctx.lineTo(sx + 5.2, py);
          ctx.lineTo(sx, py + 5.2);
          ctx.lineTo(sx - 5.2, py);
          ctx.closePath();
          ctx.fill();
          ctx.stroke();
        } else {
          ctx.fillStyle = '#f0bf7a';
          ctx.strokeStyle = '#070e16';
          ctx.lineWidth = 0.8;
          ctx.beginPath();
          ctx.arc(sx, py, 3.0, 0, Math.PI * 2);
          ctx.fill();
          ctx.stroke();
        }
      }
    }

    // Hover crosshair inside panel
    if (finite(options.hoverTs) && options.hoverTs >= xMin && options.hoverTs <= xMax) {
      const hx = xToPx(options.hoverTs);
      ctx.strokeStyle = 'rgba(226, 232, 240, 0.45)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(hx, panel.top);
      ctx.lineTo(hx, panel.top + panel.height);
      ctx.stroke();
    }

    // Active drag-zoom box
    if (options.dragBox && options.dragBox.x1 !== options.dragBox.x0) {
      const xA = Math.max(padL, Math.min(options.dragBox.x0, options.dragBox.x1));
      const xB = Math.min(padL + plotW, Math.max(options.dragBox.x0, options.dragBox.x1));
      ctx.fillStyle = 'rgba(84, 216, 207, 0.14)';
      ctx.fillRect(xA, panel.top, Math.max(1, xB - xA), panel.height);
      ctx.strokeStyle = '#54d8cf';
      ctx.lineWidth = 1;
      ctx.strokeRect(xA, panel.top, Math.max(1, xB - xA), panel.height);
    }
    ctx.restore();

    // Panel title & legend (compact above plot box so curves never collide)
    ctx.fillStyle = '#d3e1ee';
    ctx.font = '600 10.5px system-ui, sans-serif';
    ctx.textAlign = 'left';
    ctx.fillText(panel.title, padL + 2, panel.headerTop);

    const compactLegend = plotW < 360;
    if (panel.id === 'signed' && showResidual) {
      ctx.textAlign = 'right';
      ctx.fillStyle = '#f0bf7a';
      ctx.fillText('● ΔRe', padL + plotW - 44, panel.headerTop);
      ctx.fillStyle = '#ff7b89';
      ctx.fillText('◇ ΔIm', padL + plotW, panel.headerTop);
    } else if (panel.id === 'signed') {
      ctx.font = '10px ui-monospace, monospace';
      ctx.textAlign = 'right';
      if (compactLegend) {
        ctx.fillStyle = '#54d8cf';
        ctx.fillText('—Re', padL + plotW - 96, panel.headerTop);
        ctx.fillStyle = '#6aa8ff';
        ctx.fillText('--Im', padL + plotW - 60, panel.headerTop);
        ctx.fillStyle = '#f0bf7a';
        ctx.fillText('●Re', padL + plotW - 28, panel.headerTop);
        ctx.fillStyle = '#ff7b89';
        ctx.fillText('◇Im', padL + plotW, panel.headerTop);
      } else {
        ctx.fillStyle = '#54d8cf';
        ctx.fillText('— 理论 Re', padL + plotW - 148, panel.headerTop);
        ctx.fillStyle = '#6aa8ff';
        ctx.fillText('-- Im', padL + plotW - 102, panel.headerTop);
        ctx.fillStyle = '#f0bf7a';
        ctx.fillText('● 实测 Re', padL + plotW - 44, panel.headerTop);
        ctx.fillStyle = '#ff7b89';
        ctx.fillText('◇ Im', padL + plotW, panel.headerTop);
      }
    } else if (panel.id === 'phase') {
      ctx.font = '10px ui-monospace, monospace';
      ctx.textAlign = 'right';
      ctx.fillStyle = '#ff7b89';
      ctx.fillText('◆ 锚点', padL + plotW - 48, panel.headerTop);
      ctx.fillStyle = '#f0bf7a';
      ctx.fillText(showResidual ? '● 差值' : '● 实测', padL + plotW, panel.headerTop);
    }

    // X-axis tick labels only on bottom panel
    if (panel.id === 'phase') {
      ctx.fillStyle = '#93a7ba';
      ctx.font = '10px ui-monospace, monospace';
      ctx.textAlign = 'center';
      const axisY = panel.top + panel.height;
      for (const xt of xTicks) {
        const px = xToPx(xt);
        if (px < padL + 14 || px > padL + plotW - 14) continue;
        ctx.fillText(`${xt >= 0 && xt !== 0 ? '+' : ''}${formatCompact(xt, 4)}s`, px, axisY + 13);
      }
      ctx.fillStyle = '#cbd5e1';
      ctx.font = '10.5px system-ui, sans-serif';
      const axisLabel = options.timeAxis === 'transit' ? '相对于中天时刻 t_transit 偏移 (s)' : '相对于首点锚定时刻 t₀ 偏移 (s)';
      ctx.fillText(axisLabel, padL + plotW / 2, h - 5);
    }
    ctx.restore();
  }

  const layout = {
    padL,
    padR,
    plotW,
    xMin,
    xMax,
    panels,
    showResidual,
    alignedPrediction: predPts,
    alignedSamples: measPts,
    t0UtcMs: data?.t0UtcMs ?? null
  };
  canvas._fringeLayout = layout;
  return layout;
}
