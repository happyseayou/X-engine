// Pure-JS offline astronomy, multi-mode delay center, trajectory prediction, and UVW math.
// Coordinates match Center-HUB/science/independent_model.py:
//   ENU unit vector s = [cos(el)*sin(az), cos(el)*cos(az), sin(el)]
//   Geometric advance tau_i = dot(s, r_i - r_ref) / c

export const C_MPS = 299792458;
export const RAW_HZ = 320000000;
export const DEG = Math.PI / 180;
export const RAD = 180 / Math.PI;
export const SIDEREAL_DAY_S = 86164.0905;
const TAI_MINUS_UTC_NS = 37000000000n;

export const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
export const wrap360 = deg => ((deg % 360) + 360) % 360;
export const wrap180 = deg => {
  const x = ((deg + 180) % 360 + 360) % 360 - 180;
  return x === -180 ? 180 : x;
};

export function dot3(a, b) {
  return a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
}

export function norm3(a) {
  const len = Math.hypot(a[0], a[1], a[2]);
  return len > 0 ? [a[0] / len, a[1] / len, a[2] / len] : [0, 0, 1];
}

function parseBigInt(v) {
  if (typeof v === 'bigint') return v;
  if (typeof v === 'string' && /^-?\d+$/.test(v.trim())) return BigInt(v.trim());
  if (typeof v === 'number' && Number.isSafeInteger(v)) return BigInt(v);
  return null;
}

export function sample0ToUtcMs(sample0, catalog, geometry) {
  const rawSample = parseBigInt(sample0);
  if (rawSample !== null && catalog?.sky_time?.boards) {
    const boardId = catalog.boards?.[0]?.board_id;
    const key = boardId !== undefined ? String(boardId) : Object.keys(catalog.sky_time.boards)[0];
    const m = catalog.sky_time.boards[key];
    const anchorUtcNs = parseBigInt(m?.anchor_utc_ns);
    const anchorRaw = parseBigInt(m?.anchor_raw_sample0);
    if (anchorUtcNs !== null && anchorRaw !== null) {
      const board = catalog.boards?.[0];
      const local = parseBigInt(board?.local_anchor_sample0 ?? '0');
      const common = parseBigInt(board?.common_anchor_sample0 ?? '0');
      const offset = parseBigInt(catalog.raw_sample0_offsets?.[key] ?? (catalog.boards?.length > 1 ? null : '0'));
      if (offset === null || local === null || common === null) return null;
      const raw = rawSample - common + local + offset;
      const ns = anchorUtcNs + (raw - anchorRaw) * 1000000000n / BigInt(RAW_HZ);
      return {
        utcMs: Number(ns / 1000000n),
        source: 'sky_time',
        qualified: Boolean(catalog.sky_time.hardware_utc_qualified)
      };
    }
  }
  // A virtual source clock cannot date a hardware receiver's integrations.
  if (catalog?.time_kind === 'relative' || catalog?.sky_time?.source === 'system_pps') return null;
  const anchor = geometry?.receiver?.time_anchor;
  if (rawSample !== null && anchor && (anchor.kind === 'simulated' || anchor.kind === 'tai' || anchor.kind === 'utc')) {
    const taiNs = parseBigInt(anchor.anchor_tai_ns);
    const anchorS0 = parseBigInt(anchor.anchor_sample0);
    if (taiNs !== null && taiNs > 0n && anchorS0 !== null) {
      const rate = BigInt(RAW_HZ);
      const nsTai = taiNs + (rawSample - anchorS0) * 1000000000n / rate;
      const nsUtc = anchor.kind === 'utc' ? nsTai : nsTai - TAI_MINUS_UTC_NS;
      return {
        utcMs: Number(nsUtc / 1000000n),
        source: anchor.kind === 'tai' ? 'tai_anchor' : 'simulated_anchor',
        qualified: false
      };
    }
  }
  if (geometry?.time?.kind === 'simulated' && geometry.time.utc && rawSample !== null) {
    const ms = Date.parse(geometry.time.utc);
    if (Number.isFinite(ms)) {
      const elapsedMs = Number(rawSample * 1000n / BigInt(RAW_HZ));
      return { utcMs: ms + elapsedMs, source: 'contract_utc', qualified: false };
    }
  }
  return null;
}

export function snapshotAnchorUtcMs(catalog, geometry) {
  // Hub evaluates system-PPS models at normalized sample zero after applying
  // the board's raw offset. Other models use their declared sample anchor.
  const sample0 = catalog?.sky_time?.source === 'system_pps'
    ? '0'
    : geometry?.receiver?.time_anchor?.anchor_sample0;
  return parseBigInt(sample0) === null ? null : sample0ToUtcMs(sample0, catalog, geometry)?.utcMs ?? null;
}

export function utcMsToJd(ms) {
  return ms / 86400000 + 2440587.5;
}

// IAU 2006 / Capitaine GMST (deg) from JD(UT1~=UTC)
export function gmstDeg(jd) {
  const du = jd - 2451545.0;
  const T = du / 36525.0;
  const era = 360 * (0.7790572732640 + 1.00273781191135448 * du);
  const gmstArcsec =
    0.014506 +
    4612.156534 * T +
    1.3915817 * T * T -
    0.00000044 * T * T * T -
    0.000029956 * T * T * T * T -
    0.0000000368 * T * T * T * T * T;
  return wrap360(era + gmstArcsec / 3600.0);
}

export function lstDeg(jd, lonDeg) {
  return wrap360(gmstDeg(jd) + lonDeg);
}

// Lieske (1979) / Meeus J2000.0 -> epoch-of-date equatorial precession
export function precessJ2000ToDate(raDeg, decDeg, jd) {
  const T = (jd - 2451545.0) / 36525.0;
  if (Math.abs(T) < 1e-8) return { raDeg: wrap360(raDeg), decDeg };
  const zeta = (2306.2181 * T + 0.30188 * T * T + 0.017998 * T * T * T) / 3600 * DEG;
  const z = (2306.2181 * T + 1.09468 * T * T + 0.018203 * T * T * T) / 3600 * DEG;
  const theta = (2004.3109 * T - 0.42665 * T * T - 0.041833 * T * T * T) / 3600 * DEG;

  const ra = raDeg * DEG;
  const dec = decDeg * DEG;
  const cosDec = Math.cos(dec);
  const sinDec = Math.sin(dec);
  const cosRaZeta = Math.cos(ra + zeta);
  const sinRaZeta = Math.sin(ra + zeta);

  const A = cosDec * sinRaZeta;
  const B = Math.cos(theta) * cosDec * cosRaZeta - Math.sin(theta) * sinDec;
  const C = Math.sin(theta) * cosDec * cosRaZeta + Math.cos(theta) * sinDec;

  return {
    raDeg: wrap360((Math.atan2(A, B) + z) * RAD),
    decDeg: Math.asin(clamp(C, -1, 1)) * RAD
  };
}

export function horizontalToEnu(azDeg, elDeg) {
  const az = azDeg * DEG;
  const el = elDeg * DEG;
  const cosEl = Math.cos(el);
  return [cosEl * Math.sin(az), cosEl * Math.cos(az), Math.sin(el)];
}

export function enuToHorizontal(enu) {
  const [e, n, u] = norm3(enu);
  const elDeg = Math.asin(clamp(u, -1, 1)) * RAD;
  const azDeg = wrap360(Math.atan2(e, n) * RAD);
  return { azDeg, elDeg, enu: [e, n, u], aboveHorizon: elDeg >= 0 };
}

export function equatorialToHorizontal(raDeg, decDeg, latDeg, lstDegree, jd = null) {
  const app = jd !== null ? precessJ2000ToDate(raDeg, decDeg, jd) : { raDeg: wrap360(raDeg), decDeg };
  const haDeg = wrap180(lstDegree - app.raDeg);
  const ha = haDeg * DEG;
  const dec = app.decDeg * DEG;
  const lat = latDeg * DEG;

  const sinDec = Math.sin(dec), cosDec = Math.cos(dec);
  const sinLat = Math.sin(lat), cosLat = Math.cos(lat);
  const cosHa = Math.cos(ha), sinHa = Math.sin(ha);

  const e = -cosDec * sinHa;
  const n = cosLat * sinDec - sinLat * cosDec * cosHa;
  const u = sinLat * sinDec + cosLat * cosDec * cosHa;
  const elDeg = Math.asin(clamp(u, -1, 1)) * RAD;
  const azDeg = wrap360(Math.atan2(e, n) * RAD);
  return {
    azDeg,
    elDeg,
    haDeg,
    raDeg: wrap360(raDeg),
    decDeg,
    apparentRaDeg: app.raDeg,
    apparentDecDeg: app.decDeg,
    enu: [e, n, u],
    aboveHorizon: elDeg >= 0
  };
}

export function enuToEquatorial(enu, latDeg, lstDegree) {
  const [e, n, u] = norm3(enu);
  const lat = latDeg * DEG;
  const sinLat = Math.sin(lat), cosLat = Math.cos(lat);
  const sinDec = clamp(sinLat * u + cosLat * n, -1, 1);
  const decDeg = Math.asin(sinDec) * RAD;
  const ha = Math.atan2(-e, cosLat * u - sinLat * n);
  const haDeg = wrap180(ha * RAD);
  const raDeg = wrap360(lstDegree - haDeg);
  const { azDeg, elDeg } = enuToHorizontal([e, n, u]);
  return { raDeg, decDeg, haDeg, azDeg, elDeg, enu: [e, n, u], aboveHorizon: elDeg >= 0 };
}

export function angularSeparationDeg(enuA, enuB) {
  if (!enuA || !enuB) return null;
  return Math.acos(clamp(dot3(norm3(enuA), norm3(enuB)), -1, 1)) * RAD;
}

export const OBSERVATION_MODES = {
  tracking: {
    label: '连续跟踪 (tracking)',
    short: '连续跟踪',
    tone: 'teal',
    desc: 'F-engine 连续补偿几何时延与条纹相位，Delay Center 随参考天体周日运动。'
  },
  delay_only: {
    label: '仅时延跟踪 (delay_only)',
    short: '仅时延跟踪',
    tone: 'teal',
    desc: 'F-engine 补偿几何时延但关闭条纹相位旋转，Delay Center 仍指向跟踪目标。'
  },
  off: {
    label: '无补偿 / 过境天顶 (off)',
    short: '过境 / 无补偿',
    tone: 'amber',
    desc: '各通道补偿时延与相位为 0，等效 Delay Center 固定在本地天顶 (El = 90°)。'
  },
  drift_scan: {
    label: '漂移扫描 (drift_scan)',
    short: '漂移扫描',
    tone: 'amber',
    desc: '固定指向漂移过境，Delay Center 保持在本地天顶或指定地平方位。'
  },
  snapshot: {
    label: '快照冻结 (snapshot)',
    short: '快照冻结',
    tone: 'amber',
    desc: '时延与相位冻结在模型锚点，Delay Center 的地平方位和仰角固定。赤经是当前时刻的等效天球坐标。'
  },
  reverse_sign: {
    label: '反向补偿校验 (reverse_sign)',
    short: '反向补偿',
    tone: 'rose',
    desc: '人为施加负号几何时延 (−τ)，等效 Delay Center 处于方位 +180° 镜像位置。'
  },
  manual: {
    label: '手动逐路时延 (manual)',
    short: '手动时延',
    tone: 'amber',
    desc: '逐通道显式设定 delay_ns / phase_deg，按线性平面波拟合等效 Delay Center。'
  },
  fixed_azel: {
    label: '固定地平指向 (fixed_azel)',
    short: '固定 Az/El',
    tone: 'teal',
    desc: 'Delay Center 锁定在固定方位角/仰角（如静态标校塔或定点扫天）。'
  },
  offset_tracking: {
    label: '偏置指向跟踪 (offset_tracking)',
    short: '偏置跟踪',
    tone: 'teal',
    desc: 'Delay Center 相对源方向带有刻意角偏置（如离轴波束/参考场观测）。'
  },
  ephemeris: {
    label: '移动目标星历 (ephemeris)',
    short: '星历跟踪',
    tone: 'teal',
    desc: '按航点/漂移率插值追踪非恒星移动目标（太阳系天体、卫星或人工信标）。'
  }
};

export function modeMeta(mode) {
  return OBSERVATION_MODES[mode] || {
    label: `扩展模式 (${mode || 'unknown'})`,
    short: String(mode || '扩展模式'),
    tone: 'amber',
    desc: '后端下发的自定义/扩展观测模式，按当前目标与时延中心参数解析。'
  };
}

export function normalizeObservationMode(receiver) {
  if (!receiver || typeof receiver !== 'object') return 'off';
  const explicit = receiver.observation_mode;
  if (typeof explicit === 'string' && explicit.trim()) {
    const m = explicit.trim().toLowerCase();
    return m === 'correct' ? 'tracking' : m;
  }
  const variant = receiver.qualification_step?.variant || receiver.compensation || 'off';
  if (variant === 'off') return 'off';
  if (variant === 'custom') return 'custom';
  if (variant === 'fixed_azel' || receiver.delay_center?.frame === 'altaz' || receiver.target?.frame === 'altaz') {
    return 'fixed_azel';
  }
  if (receiver.delay_center?.frame === 'ephemeris' || receiver.target?.frame === 'ephemeris') {
    return 'ephemeris';
  }
  if (receiver.qualification?.model_mode === 'snapshot') return 'snapshot';
  if (variant === 'correct') return 'tracking';
  return variant;
}

export function resolveDirectionSpec(spec, site, utcMs) {
  if (!spec || typeof spec !== 'object') return null;
  const lat = site?.latitude_deg ?? 40;
  const lon = site?.longitude_deg ?? 116;
  const jd = utcMsToJd(utcMs);
  const lst = lstDeg(jd, lon);
  const frame = (spec.frame || 'icrs').toLowerCase();

  if (frame === 'zenith') {
    const eq = enuToEquatorial([0, 0, 1], lat, lst);
    return { ...eq, frame: 'zenith', fixedInEnu: true };
  }
  if (frame === 'altaz' || frame === 'horizontal') {
    const azDeg = wrap360(Number(spec.az_deg ?? 0));
    const elDeg = clamp(Number(spec.el_deg ?? 90), -90, 90);
    const enu = horizontalToEnu(azDeg, elDeg);
    const eq = enuToEquatorial(enu, lat, lst);
    return { ...eq, azDeg, elDeg, enu, aboveHorizon: elDeg >= 0, frame: 'altaz', fixedInEnu: true };
  }
  if (frame === 'ephemeris' && Array.isArray(spec.waypoints) && spec.waypoints.length) {
    const pts = [...spec.waypoints]
      .map(w => ({ ...w, ms: typeof w.utc_ms === 'number' ? w.utc_ms : Date.parse(w.utc || '') }))
      .filter(w => Number.isFinite(w.ms))
      .sort((a, b) => a.ms - b.ms);
    if (!pts.length) return null;
    let chosen;
    if (utcMs <= pts[0].ms) chosen = pts[0];
    else if (utcMs >= pts[pts.length - 1].ms) chosen = pts[pts.length - 1];
    else {
      const idx = pts.findIndex(w => w.ms >= utcMs);
      const a = pts[idx - 1], b = pts[idx];
      const t = (utcMs - a.ms) / Math.max(1, b.ms - a.ms);
      if (Number.isFinite(a.az_deg) && Number.isFinite(b.az_deg)) {
        const dAz = wrap180(b.az_deg - a.az_deg);
        return resolveDirectionSpec({
          frame: 'altaz',
          az_deg: wrap360(a.az_deg + dAz * t),
          el_deg: a.el_deg + (b.el_deg - a.el_deg) * t
        }, site, utcMs);
      }
      const dRa = wrap180((b.ra_deg ?? 0) - (a.ra_deg ?? 0));
      chosen = {
        ra_deg: wrap360((a.ra_deg ?? 0) + dRa * t),
        dec_deg: (a.dec_deg ?? 0) + ((b.dec_deg ?? 0) - (a.dec_deg ?? 0)) * t
      };
    }
    if (Number.isFinite(chosen.az_deg)) {
      return resolveDirectionSpec({ frame: 'altaz', az_deg: chosen.az_deg, el_deg: chosen.el_deg }, site, utcMs);
    }
    const hz = equatorialToHorizontal(chosen.ra_deg, chosen.dec_deg, lat, lst, jd);
    return { ...hz, frame: 'ephemeris', fixedInEnu: false };
  }

  // Default: ICRS (with optional drift rates & angular offsets)
  let ra = Number(spec.ra_deg ?? 180);
  let dec = Number(spec.dec_deg ?? 30);
  if (Number.isFinite(spec.ra_rate_deg_per_hour) || Number.isFinite(spec.dec_rate_deg_per_hour)) {
    const epochMs = Number.isFinite(spec.epoch_utc_ms) ? spec.epoch_utc_ms : utcMs;
    const dtH = (utcMs - epochMs) / 3600000;
    ra = wrap360(ra + (spec.ra_rate_deg_per_hour || 0) * dtH);
    dec = clamp(dec + (spec.dec_rate_deg_per_hour || 0) * dtH, -90, 90);
  }
  if (Number.isFinite(spec.ra_offset_deg)) ra = wrap360(ra + spec.ra_offset_deg);
  if (Number.isFinite(spec.dec_offset_deg)) dec = clamp(dec + spec.dec_offset_deg, -90, 90);
  const hz = equatorialToHorizontal(ra, dec, lat, lst, jd);
  return { ...hz, frame: 'icrs', fixedInEnu: false };
}

// Least-squares fit of unit sky direction s from manual per-channel delays:
//   dot(b_i, s) = c * tau_i
function fitPlanarDirectionFromChannels(array, channels) {
  if (!array?.antennas?.length || !Array.isArray(channels) || channels.length < 3) return null;
  const byId = new Map(array.antennas.map(a => [a.id, a.enu_m]));
  const refPos = byId.get(array.reference_antenna) || array.antennas[0].enu_m;
  const rows = [];
  for (const ch of channels) {
    const pos = ch.antenna ? byId.get(ch.antenna) : array.antennas[ch.global_input ?? ch.adc]?.enu_m;
    const delayNs = Number(ch.delay_ns);
    if (!pos || !Number.isFinite(delayNs)) continue;
    rows.push({
      b: [pos[0] - refPos[0], pos[1] - refPos[1], pos[2] - refPos[2]],
      ctau: delayNs * 1e-9 * C_MPS
    });
  }
  if (rows.length < 3) return null;

  // Check if array is planar (dU ~ 0) -> solve 2x2 in (E, N) and reconstruct U >= 0
  const maxAbsU = rows.reduce((m, r) => Math.max(m, Math.abs(r.b[2])), 0);
  if (maxAbsU < 0.05) {
    let a00 = 0, a01 = 0, a11 = 0, b0 = 0, b1 = 0;
    for (const r of rows) {
      a00 += r.b[0] * r.b[0];
      a01 += r.b[0] * r.b[1];
      a11 += r.b[1] * r.b[1];
      b0 += r.b[0] * r.ctau;
      b1 += r.b[1] * r.ctau;
    }
    const det = a00 * a11 - a01 * a01;
    if (Math.abs(det) < 1e-6) return null;
    const se = (a11 * b0 - a01 * b1) / det;
    const sn = (a00 * b1 - a01 * b0) / det;
    const horizSq = se * se + sn * sn;
    if (horizSq > 1.02) return { isPlanar: false, rmsNs: null, enu: null };
    const su = Math.sqrt(Math.max(0, 1 - horizSq));
    const enu = norm3([se, sn, su]);
    const rmsM = Math.sqrt(rows.reduce((s, r) => s + (dot3(r.b, enu) - r.ctau) ** 2, 0) / rows.length);
    const rmsNs = rmsM / C_MPS * 1e9;
    return { isPlanar: rmsNs < 1.5, rmsNs, enu };
  }

  // Full 3x3 normal equations
  const M = [[0, 0, 0], [0, 0, 0], [0, 0, 0]];
  const rhs = [0, 0, 0];
  for (const r of rows) {
    for (let i = 0; i < 3; i++) {
      rhs[i] += r.b[i] * r.ctau;
      for (let j = 0; j < 3; j++) M[i][j] += r.b[i] * r.b[j];
    }
  }
  const s = solve3x3(M, rhs);
  if (!s) return null;
  const sNorm = Math.hypot(s[0], s[1], s[2]);
  if (Math.abs(sNorm - 1) > 0.15) return { isPlanar: false, rmsNs: null, enu: null };
  const enu = norm3(s);
  const rmsM = Math.sqrt(rows.reduce((acc, r) => acc + (dot3(r.b, enu) - r.ctau) ** 2, 0) / rows.length);
  const rmsNs = rmsM / C_MPS * 1e9;
  return { isPlanar: rmsNs < 1.5, rmsNs, enu };
}

function solve3x3(A, b) {
  const m = A.map((row, i) => [...row, b[i]]);
  for (let col = 0; col < 3; col++) {
    let piv = col;
    for (let r = col + 1; r < 3; r++) {
      if (Math.abs(m[r][col]) > Math.abs(m[piv][col])) piv = r;
    }
    if (Math.abs(m[piv][col]) < 1e-9) return null;
    [m[col], m[piv]] = [m[piv], m[col]];
    const inv = 1 / m[col][col];
    for (let j = col; j < 4; j++) m[col][j] *= inv;
    for (let r = 0; r < 3; r++) {
      if (r === col) continue;
      const f = m[r][col];
      for (let j = col; j < 4; j++) m[r][j] -= f * m[col][j];
    }
  }
  return [m[0][3], m[1][3], m[2][3]];
}

export function resolveDelayCenter(mode, state, utcMs) {
  const site = state?.site || { longitude_deg: 116, latitude_deg: 40, height_m: 50 };
  const jd = utcMsToJd(utcMs);
  const lst = lstDeg(jd, site.longitude_deg);
  const baseSpec = state?.delayCenterSpec || state?.receiverSpec || state?.sourceSpec;

  if (mode === 'off' || mode === 'drift_scan') {
    const driftAltAz = mode === 'drift_scan'
      ? (state?.delayCenterSpec?.frame === 'altaz'
        ? state.delayCenterSpec
        : state?.receiverSpec?.frame === 'altaz'
          ? state.receiverSpec
          : null)
      : null;
    if (driftAltAz) {
      return { ...resolveDirectionSpec(driftAltAz, site, utcMs), mode, delaySign: 1, note: '固定方位漂移扫描' };
    }
    const eq = enuToEquatorial([0, 0, 1], site.latitude_deg, lst);
    return { ...eq, azDeg: 0, elDeg: 90, enu: [0, 0, 1], aboveHorizon: true, fixedInEnu: true, mode, delaySign: 0, note: '本地天顶 (零补偿)' };
  }

  if (mode === 'snapshot') {
    const anchorMs = state?.anchorUtcMs;
    if (!Number.isFinite(anchorMs)) return null;
    const frozen = resolveDirectionSpec(baseSpec, site, anchorMs);
    if (!frozen) return null;
    const eqAtUtc = enuToEquatorial(frozen.enu, site.latitude_deg, lst);
    return {
      ...frozen,
      raDeg: eqAtUtc.raDeg,
      decDeg: eqAtUtc.decDeg,
      haDeg: eqAtUtc.haDeg,
      fixedInEnu: true,
      anchorUtcMs: anchorMs,
      mode,
      delaySign: 1,
      note: '锚点冻结指向'
    };
  }

  if (mode === 'fixed_azel') {
    const azElSpec = state?.delayCenterSpec?.frame === 'altaz'
      ? state.delayCenterSpec
      : state?.receiverSpec?.frame === 'altaz'
        ? state.receiverSpec
        : { frame: 'altaz', az_deg: state?.fixedAzDeg ?? 180, el_deg: state?.fixedElDeg ?? 60 };
    return { ...resolveDirectionSpec(azElSpec, site, utcMs), mode, delaySign: 1, note: '固定地平指向' };
  }

  if (mode === 'reverse_sign') {
    const pos = resolveDirectionSpec(baseSpec, site, utcMs);
    if (!pos) return null;
    // Negating delay (-tau_i) flips horizontal projection for planar arrays: (-E, -N, +U)
    const mirroredEnu = [-pos.enu[0], -pos.enu[1], pos.enu[2]];
    const eq = enuToEquatorial(mirroredEnu, site.latitude_deg, lst);
    return {
      ...eq,
      mode,
      delaySign: -1,
      fixedInEnu: false,
      mirroredFrom: pos,
      note: '反向补偿 (方位 +180°)'
    };
  }

  if (mode === 'manual') {
    const fit = fitPlanarDirectionFromChannels(state?.array, state?.manualChannels);
    if (fit?.isPlanar && fit.enu) {
      const eq = enuToEquatorial(fit.enu, site.latitude_deg, lst);
      return { ...eq, fixedInEnu: true, mode, delaySign: 1, fitRmsNs: fit.rmsNs, note: `手动拟合 (RMS ${fit.rmsNs.toFixed(2)} ns)` };
    }
    return {
      enu: null,
      azDeg: null,
      elDeg: null,
      raDeg: null,
      decDeg: null,
      haDeg: null,
      aboveHorizon: true,
      fixedInEnu: true,
      nonPlanar: true,
      fitRmsNs: fit?.rmsNs ?? null,
      mode,
      delaySign: 1,
      note: '手动非平面波分布'
    };
  }

  if (mode === 'offset_tracking') {
    const base = resolveDirectionSpec(baseSpec, site, utcMs);
    if (!base) return null;
    const dAz = Number(state?.offsetAzDeg ?? 0);
    const dEl = Number(state?.offsetElDeg ?? 0);
    if (dAz !== 0 || dEl !== 0) {
      const azDeg = wrap360(base.azDeg + dAz);
      const elDeg = clamp(base.elDeg + dEl, -89.9, 89.9);
      const enu = horizontalToEnu(azDeg, elDeg);
      const eq = enuToEquatorial(enu, site.latitude_deg, lst);
      return { ...eq, azDeg, elDeg, enu, aboveHorizon: elDeg >= 0, fixedInEnu: false, mode, delaySign: 1, note: `偏置 (${dAz >= 0 ? '+' : ''}${dAz.toFixed(1)}°, ${dEl >= 0 ? '+' : ''}${dEl.toFixed(1)}°)` };
    }
    return { ...base, mode, delaySign: 1, note: '偏置跟踪' };
  }

  // tracking, delay_only, ephemeris, or forward-compatible extension modes
  const resolved = resolveDirectionSpec(baseSpec, site, utcMs);
  if (!resolved) {
    const eq = enuToEquatorial([0, 0, 1], site.latitude_deg, lst);
    return { ...eq, azDeg: 0, elDeg: 90, enu: [0, 0, 1], aboveHorizon: true, fixedInEnu: true, mode, delaySign: 0, note: '无目标，默认天顶' };
  }
  return { ...resolved, mode, delaySign: 1, note: modeMeta(mode).short };
}

export function computePerAntennaDelays(array, dir, nextDir, dtSec = 10, centerHz = 200e6, mode = 'tracking', manualChannels = null) {
  const antennas = array?.antennas || [];
  if (!antennas.length) return [];
  const refId = array.reference_antenna || antennas[0].id;
  const refPos = (antennas.find(a => a.id === refId) || antennas[0]).enu_m;
  const manualMap = new Map();
  if (mode === 'manual' && Array.isArray(manualChannels)) {
    for (const ch of manualChannels) {
      const id = ch.antenna || antennas[ch.global_input ?? ch.adc]?.id;
      if (id) manualMap.set(id, Number(ch.delay_ns) || 0);
    }
  }
  return antennas.map(ant => {
    const b = [ant.enu_m[0] - refPos[0], ant.enu_m[1] - refPos[1], ant.enu_m[2] - refPos[2]];
    let delayNs = 0;
    let delayRatePsPerS = 0;
    if (mode === 'off') {
      delayNs = 0;
    } else if (mode === 'manual') {
      delayNs = manualMap.get(ant.id) ?? 0;
    } else if (dir?.enu) {
      const sign = mode === 'reverse_sign' ? -1 : 1;
      // Note: reverse_sign dir.enu already flips E/N; for non-zero U, physical applied delay is -dot(pos_dir, b)
      const trueEnu = mode === 'reverse_sign' && dir.mirroredFrom?.enu ? dir.mirroredFrom.enu : dir.enu;
      delayNs = sign * (dot3(trueEnu, b) / C_MPS) * 1e9;
      if (nextDir?.enu && dtSec > 0) {
        const nextTrue = mode === 'reverse_sign' && nextDir.mirroredFrom?.enu ? nextDir.mirroredFrom.enu : nextDir.enu;
        const nextDelayNs = sign * (dot3(nextTrue, b) / C_MPS) * 1e9;
        delayRatePsPerS = ((nextDelayNs - delayNs) * 1000) / dtSec;
      }
    }
    const fringeRateHz = centerHz * (delayRatePsPerS * 1e-12);
    return {
      id: ant.id,
      enu: ant.enu_m,
      baseline: b,
      isReference: ant.id === refId,
      delayNs,
      delayRatePsPerS,
      fringeRateHz
    };
  });
}

export function sampleTrajectory(resolverFn, centerUtcMs, beforeHours = 3, afterHours = 3, stepMinutes = 10) {
  const pts = [];
  const startMin = -Math.round(beforeHours * 60);
  const endMin = Math.round(afterHours * 60);
  const step = Math.max(1, stepMinutes);
  for (let m = startMin; m <= endMin; m += step) {
    const utcMs = centerUtcMs + m * 60000;
    const dir = resolverFn(utcMs);
    if (!dir || !dir.enu) continue;
    pts.push({
      offsetMin: m,
      utcMs,
      ...dir,
      isPast: m < 0,
      isFuture: m > 0,
      isCurrent: m === 0
    });
  }
  return pts;
}

export function predictTransitRiseSet(raDeg, decDeg, latDeg, lonDeg, refUtcMs) {
  const lat = latDeg * DEG;
  const dec = decDeg * DEG;
  const maxElDeg = 90 - Math.abs(latDeg - decDeg);
  const minElDeg = Math.abs(latDeg + decDeg) - 90;
  const cosH0 = -Math.tan(lat) * Math.tan(dec);
  const circumpolar = cosH0 <= -1;
  const neverRises = cosH0 >= 1;

  const jd = utcMsToJd(refUtcMs);
  const lst = lstDeg(jd, lonDeg);
  const haNow = wrap180(lst - raDeg);
  const solarPerSidereal = SIDEREAL_DAY_S / 86400;
  const degToMs = deg => (deg / 360) * SIDEREAL_DAY_S * 1000;

  // Next upper transit (HA = 0)
  const dHaTransit = haNow <= 0 ? -haNow : 360 - haNow;
  const nextTransitMs = refUtcMs + degToMs(dHaTransit);

  let nextRiseMs = null, nextSetMs = null, halfDayHours = null;
  if (!circumpolar && !neverRises) {
    const h0Deg = Math.acos(clamp(cosH0, -1, 1)) * RAD;
    halfDayHours = (h0Deg / 15) * solarPerSidereal;
    const dHaRise = wrap360(-h0Deg - haNow);
    const dHaSet = wrap360(h0Deg - haNow);
    nextRiseMs = refUtcMs + degToMs(dHaRise);
    nextSetMs = refUtcMs + degToMs(dHaSet);
  }
  return { maxElDeg, minElDeg, circumpolar, neverRises, nextTransitMs, nextRiseMs, nextSetMs, halfDayHours };
}

// Local ENU baseline -> Equatorial (X, Y, Z) in meters
export function enuToEquatorialXYZ(dE, dN, dU, latDeg) {
  const lat = latDeg * DEG;
  const sinLat = Math.sin(lat), cosLat = Math.cos(lat);
  return [
    -sinLat * dN + cosLat * dU,
    dE,
    cosLat * dN + sinLat * dU
  ];
}

// Standard TMS (u, v, w) in meters for baseline (dE, dN, dU) toward direction (HA, Dec)
export function baselineToUVW(dE, dN, dU, latDeg, haDeg, decDeg) {
  const [X, Y, Z] = enuToEquatorialXYZ(dE, dN, dU, latDeg);
  const H = haDeg * DEG;
  const dec = decDeg * DEG;
  const sinH = Math.sin(H), cosH = Math.cos(H);
  const sinD = Math.sin(dec), cosD = Math.cos(dec);
  const u = sinH * X + cosH * Y;
  const v = -sinD * cosH * X + sinD * sinH * Y + cosD * Z;
  const w = cosD * cosH * X - cosD * sinH * Y + sinD * Z;
  return { u, v, w };
}

export function computeUvwData(
  array,
  inputs,
  refDir,
  site,
  utcMs,
  freqHz = 200e6,
  bandHz = null,
  trackSpanHours = 6,
  selectedRefInput = 0,
  selectedTargetInput = 1
) {
  const antennas = array?.antennas || [];
  if (antennas.length < 2 || !refDir?.enu) {
    return { baselines: [], tracks: [], focusBaseline: null, maxBaselineM: 0, maxUvM: 0, maxUvLam: 0, lambdaM: C_MPS / freqHz };
  }
  const lambdaM = C_MPS / Math.max(1e6, freqHz);
  const lat = site?.latitude_deg ?? 40;
  const lon = site?.longitude_deg ?? 116;

  // Map antenna ID -> first input & boards
  const antToInput = new Map();
  if (Array.isArray(inputs)) {
    for (const inp of inputs) {
      if (!antToInput.has(inp.antenna)) antToInput.set(inp.antenna, inp);
    }
  }
  const focusRefAnt = inputs?.[selectedRefInput]?.antenna || array.reference_antenna || antennas[0].id;
  const focusTargetAnt = inputs?.[selectedTargetInput]?.antenna || antennas[1]?.id || antennas[0].id;

  const jd = utcMsToJd(utcMs);
  const lstNow = lstDeg(jd, lon);
  const refEqNow = refDir.fixedInEnu
    ? enuToEquatorial(refDir.enu, lat, lstNow)
    : { haDeg: refDir.haDeg, decDeg: refDir.apparentDecDeg ?? refDir.decDeg, raDeg: refDir.apparentRaDeg ?? refDir.raDeg };

  const allPairs = [];
  let maxBaselineM = 0;
  for (let i = 0; i < antennas.length; i++) {
    for (let j = i + 1; j < antennas.length; j++) {
      const a = antennas[i], b = antennas[j];
      const dE = b.enu_m[0] - a.enu_m[0];
      const dN = b.enu_m[1] - a.enu_m[1];
      const dU = b.enu_m[2] - a.enu_m[2];
      const len = Math.hypot(dE, dN, dU);
      if (len > maxBaselineM) maxBaselineM = len;
      const inpA = antToInput.get(a.id);
      const inpB = antToInput.get(b.id);
      const sameBoard = Boolean(inpA && inpB && inpA.board_id === inpB.board_id);
      const isFocus = (a.id === focusRefAnt && b.id === focusTargetAnt) || (b.id === focusRefAnt && a.id === focusTargetAnt);
      const reversedFocus = isFocus && a.id === focusTargetAnt;
      const sign = reversedFocus ? -1 : 1;
      const uvw = baselineToUVW(sign * dE, sign * dN, sign * dU, lat, refEqNow.haDeg, refEqNow.decDeg);
      allPairs.push({
        key: reversedFocus ? `${b.id}-${a.id}` : `${a.id}-${b.id}`,
        antA: reversedFocus ? b.id : a.id,
        antB: reversedFocus ? a.id : b.id,
        inputA: reversedFocus ? inpB?.id : inpA?.id,
        inputB: reversedFocus ? inpA?.id : inpB?.id,
        dE: sign * dE,
        dN: sign * dN,
        dU: sign * dU,
        lenM: len,
        sameBoard,
        isFocus,
        u: uvw.u,
        v: uvw.v,
        w: uvw.w,
        uLam: uvw.u / lambdaM,
        vLam: uvw.v / lambdaM,
        wLam: uvw.w / lambdaM,
        delayNs: (uvw.w / C_MPS) * 1e9
      });
    }
  }

  // Cap track rendering to 120 representative pairs for large arrays while keeping focus + extremes
  let trackPairs = allPairs;
  if (allPairs.length > 120) {
    const sorted = [...allPairs].sort((x, y) => y.lenM - x.lenM);
    const step = Math.ceil(sorted.length / 118);
    trackPairs = sorted.filter((p, idx) => p.isFocus || idx % step === 0).slice(0, 120);
  }

  const halfMs = (trackSpanHours / 2) * 3600000;
  const steps = 48;
  const tracks = trackPairs.map(pair => {
    const points = [];
    for (let k = 0; k <= steps; k++) {
      const frac = k / steps;
      const tMs = utcMs - halfMs + frac * 2 * halfMs;
      let haDeg, decDeg, aboveHorizon;
      if (refDir.fixedInEnu) {
        const eq = enuToEquatorial(refDir.enu, lat, lstDeg(utcMsToJd(tMs), lon));
        haDeg = eq.haDeg;
        decDeg = eq.decDeg;
        aboveHorizon = refDir.elDeg >= 0;
      } else {
        const tJd = utcMsToJd(tMs);
        const hz = equatorialToHorizontal(refEqNow.raDeg, refEqNow.decDeg, lat, lstDeg(tJd, lon), null);
        haDeg = hz.haDeg;
        decDeg = refEqNow.decDeg;
        aboveHorizon = hz.aboveHorizon;
      }
      const uvw = baselineToUVW(pair.dE, pair.dN, pair.dU, lat, haDeg, decDeg);
      points.push({
        tMs,
        isPast: tMs < utcMs,
        u: uvw.u,
        v: uvw.v,
        w: uvw.w,
        uLam: uvw.u / lambdaM,
        vLam: uvw.v / lambdaM,
        delayNs: (uvw.w / C_MPS) * 1e9,
        aboveHorizon
      });
    }
    return { key: pair.key, isFocus: pair.isFocus, sameBoard: pair.sameBoard, points };
  });

  const focusBaseline = allPairs.find(p => p.isFocus) || allPairs[0] || null;
  let mfsSegment = null;
  if (focusBaseline && Array.isArray(bandHz) && bandHz.length === 2 && bandHz[0] > 0 && bandHz[1] > bandHz[0]) {
    const lamLo = C_MPS / bandHz[1];
    const lamHi = C_MPS / bandHz[0];
    mfsSegment = {
      uLamLo: focusBaseline.u / lamHi,
      vLamLo: focusBaseline.v / lamHi,
      uLamHi: focusBaseline.u / lamLo,
      vLamHi: focusBaseline.v / lamLo
    };
  }

  let maxUvM = 0;
  for (const p of allPairs) maxUvM = Math.max(maxUvM, Math.hypot(p.u, p.v));
  for (const t of tracks) {
    for (const pt of t.points) maxUvM = Math.max(maxUvM, Math.hypot(pt.u, pt.v));
  }
  return {
    baselines: allPairs,
    tracks,
    focusBaseline,
    mfsSegment,
    maxBaselineM,
    maxUvM,
    maxUvLam: maxUvM / lambdaM,
    lambdaM
  };
}

export const PREVIEW_PRESETS = {
  ring8: {
    label: '8 元 100m 圆环阵 (T510 默认)',
    array: {
      origin: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
      reference_antenna: 'A0',
      antennas: Array.from({ length: 8 }, (_, i) => ({
        id: `A${i}`,
        enu_m: [
          Math.round(50 * Math.cos((i * Math.PI) / 4) * 1000) / 1000,
          Math.round(50 * Math.sin((i * Math.PI) / 4) * 1000) / 1000,
          0
        ]
      }))
    },
    band_hz: [160000000, 240000000]
  },
  dual16: {
    label: '16 元双板同心环阵 (2×8 SPARK)',
    array: {
      origin: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
      reference_antenna: 'A0',
      antennas: Array.from({ length: 16 }, (_, i) => {
        const ring = i < 8 ? 28 : 50;
        const angle = (i % 8) * Math.PI / 4 + (i < 8 ? 0 : Math.PI / 8);
        return {
          id: `A${i}`,
          enu_m: [
            Math.round(ring * Math.cos(angle) * 1000) / 1000,
            Math.round(ring * Math.sin(angle) * 1000) / 1000,
            i < 8 ? 0 : 1.5
          ]
        };
      })
    },
    band_hz: [160000000, 240000000]
  },
  cross16: {
    label: '16 元十字阵 (东西/南北臂)',
    array: {
      origin: { longitude_deg: 116.0, latitude_deg: 40.0, height_m: 50.0 },
      reference_antenna: 'A0',
      antennas: Array.from({ length: 16 }, (_, i) => {
        if (i < 8) {
          const x = (i - 3.5) * 12;
          return { id: `A${i}`, enu_m: [x, 0, 0] };
        }
        const y = (i - 11.5) * 12;
        return { id: `A${i}`, enu_m: [0, y === 0 ? 6 : y, 0] };
      })
    },
    band_hz: [160000000, 240000000]
  }
};

export function sinc(x) {
  if (!Number.isFinite(x)) return 1;
  if (Math.abs(x) < 1e-8) return 1 - (x * x) / 6;
  return Math.sin(x) / x;
}

function manualBaselineDelaySec(manualChannels, array, refId, targetId) {
  if (!Array.isArray(manualChannels)) return 0;
  const antennas = array?.antennas || [];
  const lookup = id => {
    for (const ch of manualChannels) {
      const chId = ch.antenna || antennas[ch.global_input ?? ch.adc]?.id;
      if (chId === id && Number.isFinite(Number(ch.delay_ns))) return Number(ch.delay_ns) * 1e-9;
    }
    return 0;
  };
  return lookup(targetId) - lookup(refId);
}

/**
 * Evaluate unaligned theoretical residual delay, phase (unwrapped deg),
 * fringe rate (deg/s), and integration-smeared visibility amplitude at one instant.
 */
export function mappedSourceBaseline(context, reference, target, array) {
  const paths = context?.signal_paths;
  if (!Array.isArray(paths) || paths.length === 0) return undefined;
  const position = input => {
    const path = paths.find(p => p.board_id === input?.board_id && p.adc === input?.board_input);
    const output = path && context.outputs?.find(o => o.board_id === path.source_board_id && (o.board_input ?? o.dac) === path.dac);
    return output && array?.antennas?.find(a => a.id === output.antenna)?.enu_m;
  };
  const a = position(reference), b = position(target);
  return a && b ? b.map((value, i) => value - a[i]) : null;
}

export function evaluateFringePoint(params, utcMs) {
  const {
    baselineEnu = [0, 0, 0],
    sourceBaselineEnu = baselineEnu,
    refId = 'A0',
    targetId = 'A1',
    freqHz = 200e6,
    sourceFreqHz = null,
    centerHz = null,
    analyticSense = 1,
    integrationSec = 0.1048576,
    site = { longitude_deg: 116, latitude_deg: 40, height_m: 50 },
    mode = 'tracking',
    state = {}
  } = params || {};

  const sense = analyticSense === -1 ? -1 : 1;
  const srcHz = Number.isFinite(sourceFreqHz) && sourceFreqHz > 0 ? sourceFreqHz : freqHz;

  const evalPhaseAt = tMs => {
    const src = state?.sourceSpec ? resolveDirectionSpec(state.sourceSpec, site, tMs + (state.sourceTimeOffsetMs || 0)) : null;
    const tauSrcSec = src?.enu ? dot3(src.enu, sourceBaselineEnu) / C_MPS : 0;

    let tauDcSec = 0;
    let dc = null;
    if (mode === 'off') {
      tauDcSec = 0;
    } else if (mode === 'manual') {
      tauDcSec = manualBaselineDelaySec(state?.manualChannels, state?.array, refId, targetId);
    } else {
      dc = resolveDelayCenter(mode, state, tMs);
      const dcSign = dc?.delaySign ?? 1;
      const dcEnu = mode === 'reverse_sign' && dc?.mirroredFrom?.enu ? dc.mirroredFrom.enu : dc?.enu;
      tauDcSec = dcSign === 0 || !dcEnu ? 0 : (dcSign * dot3(dcEnu, baselineEnu)) / C_MPS;
    }

    const tauResSec = tauSrcSec - tauDcSec;
    // Match the panel phase convention (target minus reference) and backend analytic_sense (+1 default).
    const phaseRad = (mode === 'delay_only' && Number.isFinite(centerHz))
      ? 2 * Math.PI * (sense * srcHz * tauSrcSec - sense * (freqHz - centerHz) * tauDcSec)
      : 2 * Math.PI * sense * (srcHz * tauSrcSec - freqHz * tauDcSec);
    return { tauSrcSec, tauDcSec, tauResSec, phaseRad, src, dc };
  };

  const dtSec = 0.25;
  const center = evalPhaseAt(utcMs);
  const prev = evalPhaseAt(utcMs - dtSec * 1000);
  const next = evalPhaseAt(utcMs + dtSec * 1000);
  const rateRadPerS = (next.phaseRad - prev.phaseRad) / (2 * dtSec);
  const rateDegPerS = rateRadPerS * RAD;
  const amp = Math.abs(sinc(0.5 * rateRadPerS * Math.max(0, integrationSec)));
  const phaseDeg = center.phaseRad * RAD;
  return {
    utcMs,
    tauSrcNs: center.tauSrcSec * 1e9,
    tauDcNs: center.tauDcSec * 1e9,
    residualDelayNs: center.tauResSec * 1e9,
    phaseRad: center.phaseRad,
    phaseDeg,
    rateDegPerS,
    amp,
    smearingLoss: 1 - amp,
    re: amp * Math.cos(center.phaseRad),
    im: amp * Math.sin(center.phaseRad),
    src: center.src,
    dc: center.dc
  };
}

/**
 * Compute continuous theoretical fringe curves across [tMinS, tMaxS] relative to t0UtcMs.
 */
export function computeFringePrediction(params) {
  const {
    t0UtcMs = Date.now(),
    tMinS = -180,
    tMaxS = 180,
    numPoints = 361
  } = params || {};
  const count = Math.max(2, Math.round(numPoints));
  const points = [];
  let minRateAbs = Infinity;
  let maxRateAbs = 0;
  let maxSmearingLoss = 0;

  for (let i = 0; i < count; i++) {
    const tS = tMinS + ((tMaxS - tMinS) * i) / (count - 1);
    const pt = evaluateFringePoint(params, t0UtcMs + tS * 1000);
    pt.tS = tS;
    points.push(pt);
    const absRate = Math.abs(pt.rateDegPerS);
    if (absRate < minRateAbs) minRateAbs = absRate;
    if (absRate > maxRateAbs) maxRateAbs = absRate;
    if (pt.smearingLoss > maxSmearingLoss) maxSmearingLoss = pt.smearingLoss;
  }

  const centerPt = evaluateFringePoint(params, t0UtcMs);
  centerPt.tS = 0;
  const periodSec = Math.abs(centerPt.rateDegPerS) > 1e-6 ? 360 / Math.abs(centerPt.rateDegPerS) : null;

  return {
    t0UtcMs,
    tMinS,
    tMaxS,
    points,
    centerPoint: centerPt,
    centerRateDegPerS: centerPt.rateDegPerS,
    periodSec,
    maxRateDegPerS: maxRateAbs,
    maxSmearingLoss,
    evaluateAtTimeS: tS => {
      const pt = evaluateFringePoint(params, t0UtcMs + tS * 1000);
      pt.tS = tS;
      return pt;
    }
  };
}

/**
 * Align live measured complex correlation points against theoretical prediction
 * using a single measured anchor sample (phase offset + amplitude scale) and
 * unwrap measured phases cleanly outward from the anchor.
 */
export function alignMeasuredFringeSamples(samples, prediction, options = {}) {
  const { anchorIndex = 0, ampMode = 'norm' } = options;
  if (!prediction || !Array.isArray(prediction.points)) {
    return {
      alignedPrediction: [],
      alignedSamples: [],
      anchorIndex: -1,
      phaseOffsetDeg: 0,
      ampScale: 1,
      rmsResidualDeg: null,
      maxResidualDeg: null,
      meanAmpRatio: null
    };
  }

  const sorted = [...(samples || [])]
    .filter(s => Number.isFinite(s?.utcMs) && Number.isFinite(s?.phaseDeg) && Number.isFinite(s?.amp))
    .map(s => ({
      ...s,
      tS: (s.utcMs - prediction.t0UtcMs) / 1000,
      wrappedPhaseDeg: wrap180(s.phaseDeg)
    }))
    .sort((a, b) => a.tS - b.tS);

  if (!sorted.length) {
    return {
      alignedPrediction: prediction.points.map(p => ({ ...p })),
      alignedSamples: [],
      anchorIndex: -1,
      phaseOffsetDeg: 0,
      ampScale: 1,
      rmsResidualDeg: null,
      maxResidualDeg: null,
      meanAmpRatio: null
    };
  }

  const k0 = Math.max(0, Math.min(sorted.length - 1, anchorIndex));
  const anchor = sorted[k0];
  const predAtAnchor = prediction.evaluateAtTimeS(anchor.tS);
  const phaseOffsetDeg = anchor.wrappedPhaseDeg - predAtAnchor.phaseDeg;
  const safePredAmp = Math.max(1e-9, predAtAnchor.amp);
  const safeMeasAmp = Math.max(1e-12, anchor.amp);
  const ampScale = ampMode === 'coherence' ? 1 : safeMeasAmp / safePredAmp;
  const measDivisor = ampMode === 'coherence' ? safeMeasAmp : 1;

  // Unwrap measured phase outward from anchor so residual tracking avoids false 360 jumps
  const unwrapped = new Array(sorted.length);
  const predAtSample = sorted.map(s => prediction.evaluateAtTimeS(s.tS));
  unwrapped[k0] = anchor.wrappedPhaseDeg;

  const stepUnwrap = (prevIdx, nextIdx) => {
    const prevU = unwrapped[prevIdx];
    const predDelta = predAtSample[nextIdx].phaseDeg - predAtSample[prevIdx].phaseDeg;
    const rawMeas = sorted[nextIdx].wrappedPhaseDeg;
    if (Math.abs(predDelta) < 120) {
      return prevU + wrap180(rawMeas - prevU);
    }
    const expected = prevU + predDelta;
    return expected + wrap180(rawMeas - expected);
  };

  for (let i = k0 + 1; i < sorted.length; i++) {
    unwrapped[i] = stepUnwrap(i - 1, i);
  }
  for (let i = k0 - 1; i >= 0; i--) {
    unwrapped[i] = stepUnwrap(i + 1, i);
  }

  const alignedPrediction = prediction.points.map(p => {
    const phaseDeg = p.phaseDeg + phaseOffsetDeg;
    const phaseRad = phaseDeg * DEG;
    const amp = p.amp * ampScale;
    return {
      ...p,
      phaseDeg,
      phaseRad,
      amp,
      re: amp * Math.cos(phaseRad),
      im: amp * Math.sin(phaseRad)
    };
  });

  let sumSqErr = 0;
  let maxErr = 0;
  let sumAmpRatio = 0;
  let ampCount = 0;

  const alignedSamples = sorted.map((s, idx) => {
    const predPt = predAtSample[idx];
    const predPhaseDeg = predPt.phaseDeg + phaseOffsetDeg;
    const phaseDeg = unwrapped[idx];
    const residualDeg = wrap180(phaseDeg - predPhaseDeg);
    const absRes = Math.abs(residualDeg);
    sumSqErr += residualDeg * residualDeg;
    if (absRes > maxErr) maxErr = absRes;

    const scaledAmp = s.amp / measDivisor;
    const predScaledAmp = predPt.amp * ampScale;
    if (predScaledAmp > 1e-12) {
      sumAmpRatio += scaledAmp / predScaledAmp;
      ampCount++;
    }
    const rad = phaseDeg * DEG;
    const re = Number.isFinite(s.re) ? s.re / measDivisor : scaledAmp * Math.cos(rad);
    const im = Number.isFinite(s.im) ? s.im / measDivisor : scaledAmp * Math.sin(rad);
    const predRad = predPhaseDeg * DEG;
    return {
      ...s,
      isAnchor: idx === k0,
      phaseDeg,
      predPhaseDeg,
      residualDeg,
      amp: scaledAmp,
      predAmp: predScaledAmp,
      residualAmp: scaledAmp - predScaledAmp,
      residualRe: re - predScaledAmp * Math.cos(predRad),
      residualIm: im - predScaledAmp * Math.sin(predRad),
      re,
      im
    };
  });

  return {
    alignedPrediction,
    alignedSamples,
    anchorIndex: k0,
    phaseOffsetDeg,
    ampScale,
    rmsResidualDeg: Math.sqrt(sumSqErr / alignedSamples.length),
    maxResidualDeg: maxErr,
    meanAmpRatio: ampCount ? sumAmpRatio / ampCount : null
  };
}
