"""Private casacore worker for mswriter. Its socket carries framed binary rows."""

import datetime as dt
import json
import math
import os
from pathlib import Path
import struct
import sys

import hashlib
import importlib.metadata
import astropy.units as u
from astropy.coordinates import AltAz, EarthLocation, SkyCoord
from astropy.time import Time
from astropy.utils import iers
from astropy_iers_data import IERS_A_FILE, IERS_LEAP_SECOND_FILE
import erfa
import numpy as np
from casacore import tables

RAW_HZ = 320_000_000
SECOND_NS = 1_000_000_000
DAY = 86_400
UNIX_JD = 2_440_587.5
MJD_JD = 2_400_000.5
CORR_CODE = {("X", "X"): 9, ("X", "Y"): 10, ("Y", "X"): 11, ("Y", "Y"): 12}
UVW_MODEL = "Astropy ICRS/AltAz vacuum, pinned IERS-A, ENU north +/-1 arcmin, ANTENNA2-ANTENNA1"
PINS = {"astropy": "7.2.0", "pyerfa": "2.0.1.5", "astropy-iers-data": "0.2026.11.2.0.34.55", "numpy": "2.3.5"}


def earth_orientation():
    versions = {k: importlib.metadata.version(k) for k in PINS}
    require(versions == PINS, f"UVW dependency mismatch: {versions}, expected {PINS}")
    iers.conf.auto_download = False
    iers.conf.auto_max_age = None
    iers.conf.iers_degraded_accuracy = "error"
    table = iers.IERS_A.open(IERS_A_FILE)
    iers.earth_orientation_table.set(table)
    iers.LeapSeconds.open(IERS_LEAP_SECOND_FILE).update_erfa_leap_seconds()
    return table, dict(model=UVW_MODEL, packages=versions,
        iers_sha256=hashlib.sha256(Path(IERS_A_FILE).read_bytes()).hexdigest(),
        leap_sha256=hashlib.sha256(Path(IERS_LEAP_SECOND_FILE).read_bytes()).hexdigest())


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unsigned(value):
    require(isinstance(value, str) and value.isascii() and value.isdecimal(), "expected decimal identity/time")
    result = int(value)
    require(result < 2**64, "identity/time outside uint64")
    return result


def two_part(ns):
    day, residual = divmod(ns, DAY * SECOND_NS)
    return UNIX_JD + day, residual / (DAY * SECOND_NS)


def pps_utc_to_tai(ns):
    second, fraction = divmod(ns, SECOND_NS)
    date = dt.datetime(1970, 1, 1) + dt.timedelta(seconds=second)
    utc = erfa.dtf2d("UTC", date.year, date.month, date.day, date.hour, date.minute,
                     date.second + fraction / SECOND_NS)
    return erfa.utctai(*utc)


def time_anchor(contract):
    """Return common sample0, split TAI JD and provenance of the UTC binding."""
    science = contract["science"]
    model = science.get("model") or {}
    sky = science.get("sky_time") or model.get("sky_time") or {}
    anchors = []
    requested = ((science.get("environment") or {}).get("sky_time") or {}).get("source")
    if requested == "system_pps" or sky.get("source") == "system_pps":
        require(sky.get("source") == "system_pps" and unsigned(sky.get("mapping_id")) > 0,
                "measured sky UTC lacks a mapping ID")
        if model.get("sky_time") is not None:
            require(model["sky_time"] == sky, "receiver and writer UTC mappings disagree")
        offsets = science.get("raw_sample0_offsets")
        if offsets is None:
            offsets = model.get("raw_sample0_offsets") or {}
        if model.get("raw_sample0_offsets") is not None:
            require(model["raw_sample0_offsets"] == offsets, "receiver and writer PPS offsets disagree")
        local = ((science.get("environment") or {}).get("sky_time") or {}).get("label_policy") == "local_unverified"
        if local:
            require(sky.get("clock_status", {}).get("externally_verified") is False and sky.get("hardware_utc_qualified") is False, "local UTC must remain unverified")
        for board in contract["boards"]:
            name = str(board["board_id"])
            evidence = sky.get("boards", {}).get(name, {})
            require(evidence.get("utc_label_source") == ("local_unverified" if local else "synchronized_system_clock"),
                    f"board {name} lacks qualified PPS UTC labels")
            require(len(contract["boards"]) == 1 or name in offsets,
                    f"board {name} lacks a committed PPS epoch offset")
            utc_ns = unsigned(evidence.get("anchor_utc_ns"))
            require(utc_ns > 0 and utc_ns % SECOND_NS == 0, f"board {name} lacks an integer UTC second")
            common = (unsigned(evidence.get("anchor_raw_sample0"))
                      - unsigned(offsets.get(name, "0"))
                      - unsigned(board["local_anchor_sample0"])
                      + unsigned(board["common_anchor_sample0"]))
            anchors.append((common, pps_utc_to_tai(utc_ns)))
        origin = "local_unverified_pps" if local else "system_pps"
    else:
        declared = {row["board_id"]: row["time"] for row in model.get("board_times", [])}
        origin = contract["time_kind"]
        require(origin in ("simulated", "tai"), "MS requires a frozen UTC mapping. Use HDF5 for relative time.")
        for board in contract["boards"]:
            row = declared.get(board["board_id"], {})
            require(row.get("kind") == origin and row.get("speed", 1) == 1, "missing board UTC mapping")
            ns = unsigned(row.get("anchor_tai_ns"))
            require(ns > 0, "missing board TAI epoch")
            common = (unsigned(row["anchor_sample0"]) - unsigned(board["local_anchor_sample0"])
                      + unsigned(board["common_anchor_sample0"]))
            anchors.append((common, two_part(ns)))
    first, tai = anchors[0]
    for sample, epoch in anchors[1:]:
        dt_seconds = ((epoch[0] - tai[0]) + (epoch[1] - tai[1])) * DAY
        require(abs(dt_seconds - (sample - first) / RAW_HZ) <= 0.001,
                "board time mappings disagree on the common UTC anchor")
    return first, tai, origin


def phase_center(phase):
    phase = phase or {}
    direction = phase.get("direction") or {}
    if direction.get("frame") == "altaz":
        az, el = float(direction["az_deg"]), float(direction["el_deg"])
        require(math.isfinite(az) and math.isfinite(el) and 0 <= az < 360 and -90 <= el <= 90,
                "Az/El coordinates outside range")
        return ("altaz", math.radians(az), math.radians(el)), phase.get("revision_id"), phase.get("compensation")
    require(direction.get("frame") == "icrs", "MS requires an explicit ICRS or Az/El phase center")
    ra, dec = float(direction["ra_deg"]), float(direction["dec_deg"])
    require(0 <= ra < 360 and -90 <= dec <= 90, "ICRS coordinates outside range")
    return (math.radians(ra), math.radians(dec)), phase.get("revision_id"), phase.get("compensation")


class Geometry:
    def __init__(self, contract, write_ms=True):
        self.contract = contract
        self.eop, self.info = earth_orientation()
        science = contract["science"]
        self.anchor_sample, self.anchor_tai, self.utc_origin = time_anchor(contract)
        self.start = unsigned(contract["start_sample0"])
        self.phase = phase_center(science.get("visibility_phase_center"))
        self.options = ((science.get("metadata") or {}).get("ms") or {}) if write_ms else {}
        require(isinstance(self.options, dict) and not set(self.options) - {"project", "observer", "telescope_name", "field_name"}, "unknown MS settings")
        require(all(isinstance(v, str) and len(v) <= 128 and all(ord(c) >= 32 and ord(c) != 127 for c in v)
                    for v in self.options.values()), "MS settings must be printable strings of at most 128 characters")
        array = (science.get("environment") or {}).get("array") or (science.get("model") or {}).get("array")
        require(isinstance(array, dict), "MS requires frozen array geometry")
        site = array["origin"]
        lon, lat = [math.radians(float(site[k])) for k in ("longitude_deg", "latitude_deg")]
        height = float(site["height_m"])
        self.site = EarthLocation.from_geodetic(lon*u.rad, lat*u.rad, height*u.m)
        require(abs(lon) <= math.pi and abs(lat) <= math.pi / 2 and math.isfinite(height),
                "non-finite or invalid WGS84 site")
        sl, cl, sp, cp = math.sin(lon), math.cos(lon), math.sin(lat), math.cos(lat)
        enu_to_xyz = np.array([[-sl, -sp * cl, cp * cl],
                               [cl, -sp * sl, cp * sl],
                               [0, cp, sp]])
        xyz = erfa.gd2gc(1, lon, lat, height)
        self.names = sorted({row["antenna"] for row in contract["inputs"]})
        catalog = {row["id"]: row for row in array["antennas"]}
        require(len(catalog) == len(array["antennas"]), "ambiguous antenna geometry")
        self.positions = []
        offsets = []
        self.diameter = []
        self.mount = []
        for name in self.names:
            row = catalog[name]
            enu = np.asarray(row["enu_m"], dtype=np.float64)
            require(enu.shape == (3,) and np.all(np.isfinite(enu)), f"invalid ENU for {name}")
            offsets.append(enu)
            self.positions.append(xyz + enu_to_xyz @ enu)
            diameter = float(row.get("dish_diameter_m", 0))
            require(math.isfinite(diameter) and diameter >= 0, f"invalid diameter for {name}")
            self.diameter.append(diameter)
            self.mount.append(row.get("mount", ""))
        self.positions = np.array(self.positions)
        self.receptors = sorted({row["polarization"] for row in contract["inputs"]})
        require(not write_ms or set(self.receptors) <= {"X", "Y"}, "MS v1 accepts linear X/Y receptor labels")
        self.correlations = [(a, b) for a in self.receptors for b in self.receptors]
        inputs = {(row["antenna"], row["polarization"]): row["id"] for row in contract["inputs"]}
        ninput = len(inputs)
        pairs = {(i, j): index for index, (i, j) in enumerate(
            (i, j) for i in range(ninput) for j in range(i, ninput))}
        self.ant_pairs = [(i, j) for i in range(len(self.names)) for j in range(i, len(self.names))]
        self.nbl = len(self.ant_pairs)
        self.ant1, self.ant2 = np.array(self.ant_pairs, dtype=np.int32).T
        self.baselines = np.subtract(np.array(offsets)[self.ant2], np.array(offsets)[self.ant1])
        self.indices = np.zeros((self.nbl, len(self.correlations)), dtype=np.intp)
        self.conjugate = np.ones_like(self.indices, dtype=np.int64)
        self.available = np.zeros_like(self.indices, dtype=bool)
        self.input1 = np.zeros_like(self.indices)
        self.input2 = np.zeros_like(self.indices)
        for bl, (a1, a2) in enumerate(self.ant_pairs):
            for corr, (p1, p2) in enumerate(self.correlations):
                i, j = inputs.get((self.names[a1], p1)), inputs.get((self.names[a2], p2))
                if i is None or j is None:
                    continue
                self.available[bl, corr] = True
                self.input1[bl, corr], self.input2[bl, corr] = i, j
                self.indices[bl, corr] = pairs[min(i, j), max(i, j)]
                self.conjugate[bl, corr] = 1 if i <= j else -1
        self.npair = len(pairs)
        calibration = (contract["science"].get("metadata") or {}).get("calibration") or {}
        self.spurs = calibration.get("fixed_spurs", (calibration.get("reference") or {}).get("fixed_spurs")) or []
        assignment = next(row for row in contract["assignments"] if row["node_id"] == contract["node_id"])
        self.blocks = sorted(assignment["blocks"], key=lambda b: b if b < 8 else b - 16)
        self.width = contract["sample_rate_hz"] / contract["fft_length"]
        self.stride = 4096 if contract["sample_rate_hz"] == RAW_HZ else 8192
        _, predicted = self.epoch(self.start, [0, unsigned(contract["end_sample0"]) - self.start])
        self.info.update(antennas=self.names, blocks=self.blocks, utc_origin=self.utc_origin,
                         pairs="upper triangle including diagonal", units="m",
                         iers_prediction_at_bounds=predicted)

    def tai(self, start_sample0, offset):
        days, ticks = divmod(start_sample0 - self.anchor_sample, RAW_HZ * DAY)
        return self.anchor_tai[0] + days, self.anchor_tai[1] + (ticks + np.asarray(offset)) / (RAW_HZ * DAY)

    def utc_day(self, start_sample0, offset):
        utc1, utc2 = erfa.taiutc(*self.tai(start_sample0, offset))
        return (utc1 - MJD_JD) + utc2

    def epoch(self, first, offsets):
        t = Time(*self.tai(first, offsets), format="jd", scale="tai").utc
        _, ut = self.eop.ut1_utc(t, return_status=True)
        _, _, pm = self.eop.pm_xy(t, return_status=True)
        require(np.all(ut >= 0) and np.all(pm >= 0), "outside pinned IERS coverage")
        return t, bool(np.any((ut == iers.FROM_IERS_A_PREDICTION) | (pm == iers.FROM_IERS_A_PREDICTION)))

    def frame(self, times):
        return AltAz(obstime=times, location=self.site, pressure=0*u.hPa)

    def icrs(self, direction, start_sample0, offset):
        if len(direction) == 2:
            return direction
        _, az, el = direction
        t, _ = self.epoch(start_sample0, offset)
        sky = SkyCoord(az=az*u.rad, alt=el*u.rad, frame=self.frame(t)).icrs
        return sky.ra.rad, sky.dec.rad

    def basis(self, first, offsets, direction):
        times, predicted = self.epoch(first, offsets)
        if len(direction) == 2:
            ra, dec = direction
        else:
            _, az, el = direction
            sky = SkyCoord(az=az*u.rad, alt=el*u.rad, frame=self.frame(times)).icrs
            ra, dec = sky.ra.rad, sky.dec.rad
        # Follow the same meridian across either pole. At the pole itself
        # the declared RA defines the north tangent.
        d = np.asarray(dec) + np.array([[0], [1], [-1]]) * np.deg2rad(1/60)
        crossed = np.abs(d) > math.pi/2
        sky = SkyCoord(ra=(ra + math.pi*crossed)*u.rad,
                       dec=np.where(crossed, np.sign(d)*math.pi - d, d)*u.rad, frame="icrs")
        horizon = sky.transform_to(self.frame(times))
        a, e = horizon.az.rad, horizon.alt.rad
        w, north, south = np.stack([np.cos(e)*np.sin(a), np.cos(e)*np.cos(a), np.sin(e)], axis=-1)
        if len(direction) == 3:
            w[:] = [math.cos(el)*math.sin(az), math.cos(el)*math.cos(az), math.sin(el)]
        east = np.cross(north - south, w)
        norm = np.linalg.norm(east, axis=-1, keepdims=True)
        require(np.all(norm > 1e-8), "degenerate UVW tangent")
        east /= norm
        return np.stack([east, np.cross(w, east), w], axis=1), predicted

    def project(self, first, last, detail):
        phase = phase_center(detail.get("visibility_phase_center"))
        runs = detail["valid_runs"]
        tags = set()
        for run in runs:
            for board, context in zip(self.contract["boards"], run["contexts"], strict=True):
                if context is not None and any(valid and self.contract["inputs"][i]["board_id"] == board["board_id"]
                                               for i, valid in enumerate(run["valid_inputs"])):
                    tags.add(int(context["model_tag"]))
        require(not tags or (phase[1] is not None and tags == {unsigned(phase[1])}),
                "contributing SPEC model revisions differ from the scheduled phase center")
        centroid, exposure = map(np.array, zip(*(self.coverage(runs, b, first, last-first)
                                                  for b in self.blocks)))
        unique, index = np.unique(centroid.ravel(), return_inverse=True)
        basis, predicted = self.basis(first, unique, phase[0])
        uvw = np.einsum("bnij,nj->bni", basis[index.reshape(centroid.shape)], self.baselines)
        return phase, centroid, exposure, uvw, predicted

    def coverage(self, runs, block, first, span):
        samples = np.zeros_like(self.indices, dtype=np.int64)
        moment = np.zeros_like(self.indices, dtype=np.float64)
        for run in runs:
            if run["block"] != block:
                continue
            valid = np.asarray(run["valid_inputs"], dtype=bool)
            mask = self.available & valid[self.input1] & valid[self.input2]
            n = run["spectra"]
            offset = unsigned(run["first_sample0"]) - first
            samples[mask] += n
            moment[mask] += n * (offset + n * self.stride / 2)
        total = samples.sum(axis=1)
        centroid = np.divide(moment.sum(axis=1), total, out=np.full(self.nbl, span / 2), where=total != 0)
        exposure = total * (self.stride / RAW_HZ) / np.maximum(1, self.available.sum(axis=1))
        return centroid, exposure


def write_columns(table, first, columns):
    size = len(next(iter(columns.values())))
    table.addrows(size)
    for name, values in columns.items():
        table.putcol(name, values, startrow=first, nrow=size)


class MeasurementSet:
    def __init__(self, path, manifest, geometry=None):
        self.path = Path(path)
        require(not os.path.lexists(self.path), "Measurement Set already exists")
        self.geometry = geometry or Geometry(manifest["contract"])
        self.options = self.geometry.options
        self.fields = {}
        self.products = 0
        self.prediction_used = False
        self.ms = tables.default_ms(str(self.path), tables.maketabdesc([
            tables.makearrcoldesc("DATA", 0j, ndim=2, valuetype="complex"),
            tables.makearrcoldesc("WEIGHT_SPECTRUM", 0., ndim=2, valuetype="float"),
            *(tables.makearrcoldesc(name, 0, ndim=2, valuetype="int64") for name in
              ("XENGINE_SUM_RE", "XENGINE_SUM_IM", "XENGINE_VALID_COUNT", "XENGINE_FLAGS")),
            *(tables.makescacoldesc(name, "") for name in
              ("XENGINE_DUMP_INDEX", "XENGINE_START_SAMPLE0", "XENGINE_END_SAMPLE0"))
        ]))
        self.ms.putcolkeyword("UVW", "MEASINFO", {"type": "uvw", "Ref": "ICRS"})
        self.ms.putcolkeyword("FLAG_CATEGORY", "CATEGORY", ["XENGINE_INPUT_QUALITY", "FIXED_SPUR", "TRANSPORT_MISSING"])
        self.ms.putkeyword("XENGINE_MANIFEST", json.dumps(manifest, separators=(",", ":")))
        self.ms.putkeyword("XENGINE_UVW_MODEL", UVW_MODEL)
        self.ms.putkeyword("XENGINE_UVW_INFO", json.dumps(self.geometry.info))
        self.ms.putkeyword("XENGINE_UTC_ORIGIN", self.geometry.utc_origin)
        self.ms.putkeyword("XENGINE_TIME_REFERENCE",
                           "TIME is interval midpoint. TIME_CENTROID weights spectrum centers by joint per-correlation counts.")
        self.ms.putkeyword("XENGINE_EXPOSURE_REFERENCE",
                           "Mean joint effective time over physically present correlations. Exact validity is in XENGINE_PROVENANCE.")
        self.ms.putkeyword("XENGINE_WEIGHT_REFERENCE",
                           "Relative, uncalibrated: valid count in unflagged cells. SIGMA is its relative proxy.")
        self.ms.putkeyword("XENGINE_COMMITTED_PRODUCTS", "0")
        self.provenance = tables.table(str(self.path / "XENGINE_PROVENANCE"), tables.maketabdesc([
            tables.makescacoldesc("KIND", ""),
            tables.makescacoldesc("DUMP_INDEX", ""),
            tables.makescacoldesc("JSON", ""),
        ]), readonly=False, ack=False)
        self.ms.putkeyword("XENGINE_PROVENANCE", self.provenance)
        self.initialize_subtables()
        self.flush()

    def subtable(self, name):
        return tables.table(str(self.path / name), readonly=False, ack=False)

    def initialize_subtables(self):
        g = self.geometry
        with self.subtable("ANTENNA") as t:
            for index, name in enumerate(g.names):
                self.putrow(t, {"NAME": name, "STATION": name, "TYPE": "GROUND-BASED", "MOUNT": g.mount[index],
                                "POSITION": g.positions[index], "OFFSET": [0., 0., 0.],
                                "DISH_DIAMETER": g.diameter[index], "FLAG_ROW": False})
        nrec = len(g.receptors)
        with self.subtable("FEED") as t:
            for index, _ in enumerate(g.names):
                self.putrow(t, {"ANTENNA_ID": index, "FEED_ID": 0, "BEAM_ID": -1, "SPECTRAL_WINDOW_ID": -1,
                                "TIME": 0., "INTERVAL": 0., "NUM_RECEPTORS": nrec, "POSITION": [0., 0., 0.],
                                "BEAM_OFFSET": np.zeros((nrec, 2)), "POLARIZATION_TYPE": g.receptors,
                                "POL_RESPONSE": np.eye(nrec, dtype=np.complex64),
                                "RECEPTOR_ANGLE": np.zeros(nrec)})
        with self.subtable("POLARIZATION") as t:
            self.putrow(t, {"NUM_CORR": len(g.correlations), "FLAG_ROW": False,
                            "CORR_TYPE": [CORR_CODE[pair] for pair in g.correlations],
                            "CORR_PRODUCT": np.array([[g.receptors.index(p) for p in pair] for pair in g.correlations], dtype=np.int32)})
        with self.subtable("SPECTRAL_WINDOW") as spw, self.subtable("DATA_DESCRIPTION") as desc:
            width = np.full(256, g.width)
            for index, block in enumerate(g.blocks):
                raw = np.arange(block * 256, (block + 1) * 256)
                frequency = g.contract["center_hz"] + np.where(raw < 2048, raw, raw - 4096) * g.width
                self.putrow(spw, {"NAME": f"SPEC_BLOCK_{block}", "NUM_CHAN": 256, "MEAS_FREQ_REF": 5,
                                  "CHAN_FREQ": frequency, "REF_FREQUENCY": float(frequency[0]), "CHAN_WIDTH": width,
                                  "TOTAL_BANDWIDTH": g.width * 256, "EFFECTIVE_BW": width, "RESOLUTION": width,
                                  "NET_SIDEBAND": 1, "IF_CONV_CHAIN": 0, "FREQ_GROUP": 0, "FREQ_GROUP_NAME": "",
                                  "FLAG_ROW": False})
                self.putrow(desc, {"SPECTRAL_WINDOW_ID": index, "POLARIZATION_ID": 0, "FLAG_ROW": False})
        with self.subtable("FIELD") as t:
            for column in ("DELAY_DIR", "PHASE_DIR", "REFERENCE_DIR"):
                t.putcolkeyword(column, "MEASINFO", {"type": "direction", "Ref": "ICRS"})
        self.field(g.phase, g.start)
        with self.subtable("OBSERVATION") as t:
            start = float(g.utc_day(g.start, 0) * DAY)
            self.putrow(t, {"TELESCOPE_NAME": self.options.get("telescope_name") or "T510",
                            "OBSERVER": self.options.get("observer", ""), "PROJECT": self.options.get("project", ""), "SCHEDULE_TYPE": "",
                            "SCHEDULE": np.array([], dtype=str), "LOG": np.array([], dtype=str), "TIME_RANGE": [start, start], "RELEASE_DATE": start,
                            "FLAG_ROW": False})
        with self.subtable("PROCESSOR") as t:
            self.putrow(t, {"TYPE": "CORRELATOR", "SUB_TYPE": "xengine", "MODE_ID": -1, "TYPE_ID": -1, "FLAG_ROW": False})

    @staticmethod
    def putrow(table, columns):
        index = table.nrows()
        table.addrows(1)
        for name, values in columns.items():
            table.putcell(name, index, values)
        return index

    def field(self, phase, first, offset=0):
        key = phase if len(phase[0]) == 2 else (phase, first, offset)
        if key in self.fields:
            return self.fields[key]
        direction, revision, compensation = phase
        coordinates = np.array([self.geometry.icrs(direction, first, offset)], dtype=np.float64)
        with self.subtable("FIELD") as t:
            index = self.putrow(t, {"NAME": self.options.get("field_name") or f"phase-center-{revision or len(self.fields)}",
                                    "CODE": compensation or "declared", "TIME": float(self.geometry.utc_day(first, offset) * DAY),
                                    "PHASE_DIR": coordinates, "DELAY_DIR": coordinates, "REFERENCE_DIR": coordinates,
                                    "NUM_POLY": 0, "SOURCE_ID": -1, "FLAG_ROW": False})
        if len(direction) == 3:
            # Only the latest horizon field can be reused; avoid accumulating
            # a Python cache entry for every integration of a long drift scan.
            for old in [item for item in self.fields if len(item) == 3 and isinstance(item[0], tuple) and len(item[0]) == 3]:
                del self.fields[old]
        self.fields[key] = index
        return index

    def row(self, payload, rejected=None, export=False):
        g = self.geometry
        first, last, dump, metadata_size = struct.unpack_from("<QQQI", payload)
        cells = 256 * len(g.blocks) * g.npair
        sums = np.frombuffer(payload, "<i8", cells * 2, offset=28).reshape((-1, g.npair, 2))
        counts = np.frombuffer(payload, "<u8", cells, offset=28 + cells * 16).reshape((-1, g.npair))
        flags = np.frombuffer(payload, "<u4", cells, offset=28 + cells * 24).reshape((-1, g.npair))
        metadata = payload[28 + cells * 28:]
        require(len(metadata) == metadata_size, "invalid MS row provenance size")
        detail = json.loads(metadata)
        phase, centers, exposures, uvw, predicted = g.project(first, last, detail)
        if export:
            # HDF5 can commit in parallel with the MS column writes.
            reply(ok=True, binary=uvw.astype("<f8", copy=False).tobytes(), predicted=predicted)
        self.prediction_used |= predicted
        span = last - first
        field = self.field(phase, first, span / 2)
        time_mid = float(g.utc_day(first, span / 2) * DAY)
        for spw, block in enumerate(g.blocks):
            sl = slice(spw * 256, (spw + 1) * 256)
            selected = sums[sl][:, g.indices, :].transpose(1, 0, 2, 3)
            re = np.where(g.available[:, None, :], selected[..., 0], 0)
            im = np.where(g.available[:, None, :], selected[..., 1] * g.conjugate[:, None, :], 0)
            count = np.where(g.available[:, None, :], counts[sl][:, g.indices].transpose(1, 0, 2), 0).astype(np.int64)
            original_flags = np.where(g.available[:, None, :], flags[sl][:, g.indices].transpose(1, 0, 2), 1).astype(np.int64)
            # Rust validates counts and classifies the original per-input
            # runs. A raw flag remains evidence even for a usable mean.
            if rejected is None or detail.get("schema") != "xengine.valid-runs.v1":
                bad = (original_flags != 0) | (count == 0)
            else:
                mask = np.zeros(g.npair, dtype=bool)
                mask[rejected.get(str(block), [])] = True
                bad = (count == 0) | mask[g.indices][:, None, :]
            mean = np.divide(re + 1j * im, count, out=np.zeros(count.shape, dtype=np.complex128), where=count > 0)
            spur = np.zeros_like(bad)
            for item in g.spurs:
                idx, chan = divmod(item["bin"], 256)
                if idx != block:
                    continue
                if item.get("all"):
                    hit = g.available
                elif "input" in item:
                    hit = (g.input1 == item["input"]) | (g.input2 == item["input"])
                else:
                    i, j = item["pair"]
                    hit = ((g.input1 == i) & (g.input2 == j)) | ((g.input1 == j) & (g.input2 == i))
                spur[:, chan, :] |= hit & g.available
            transport = np.full_like(bad, detail.get("schema") == "xengine.transport-missing.v1")
            categories = np.stack((bad & ~transport, spur, transport), axis=1)
            bad = bad | spur
            weights = np.where(bad, 0, count).astype(np.float32)
            weight = weights.mean(axis=1)
            sigma = np.divide(1., np.sqrt(weight), out=np.zeros_like(weight), where=weight > 0)
            centroid, exposure = centers[spw], exposures[spw]
            def constant(item):
                return [item] * g.nbl
            write_columns(self.ms, self.ms.nrows(), {
                "UVW": uvw[spw], "TIME": constant(time_mid),
                "TIME_CENTROID": g.utc_day(first, centroid) * DAY, "INTERVAL": constant(span / RAW_HZ),
                "EXPOSURE": exposure, "ANTENNA1": g.ant1, "ANTENNA2": g.ant2,
                "DATA": mean.astype(np.complex64), "FLAG": bad, "FLAG_ROW": bad.all(axis=(1, 2)),
                "FLAG_CATEGORY": categories, "WEIGHT_SPECTRUM": weights, "WEIGHT": weight, "SIGMA": sigma,
                "DATA_DESC_ID": constant(spw), "FIELD_ID": constant(field), "PROCESSOR_ID": constant(0),
                "ARRAY_ID": constant(0), "OBSERVATION_ID": constant(0), "SCAN_NUMBER": constant(1),
                "STATE_ID": constant(-1), "FEED1": constant(0), "FEED2": constant(0),
                "XENGINE_SUM_RE": re, "XENGINE_SUM_IM": im, "XENGINE_VALID_COUNT": count,
                "XENGINE_FLAGS": original_flags, "XENGINE_DUMP_INDEX": constant(str(dump)),
                "XENGINE_START_SAMPLE0": constant(str(first)), "XENGINE_END_SAMPLE0": constant(str(last)),
            })
        self.putrow(self.provenance, {"KIND": "product", "DUMP_INDEX": str(dump), "JSON": metadata.decode()})
        self.flush()
        self.products += 1
        self.ms.putkeyword("XENGINE_COMMITTED_PRODUCTS", str(self.products))
        self.ms.flush()
        return uvw, predicted

    def event(self, payload):
        self.putrow(self.provenance, {"KIND": "event", "DUMP_INDEX": "", "JSON": payload.decode()})
        self.provenance.flush()

    def flush(self):
        self.provenance.flush()
        self.ms.flush(recursive=True)

    def seal(self, end, result):
        g = self.geometry
        with self.subtable("OBSERVATION") as t:
            t.putcell("TIME_RANGE", 0, [float(g.utc_day(s, 0) * DAY) for s in (g.start, unsigned(end))])
        self.ms.putkeyword("XENGINE_IERS_PREDICTION_USED", self.prediction_used)
        self.ms.putkeyword("XENGINE_RECORDING_RESULT", json.dumps(result, separators=(",", ":")))
        self.flush()
        self.provenance.close()
        self.ms.close()
        for base, _, files in os.walk(self.path, topdown=False):
            for name in files + [""]:
                fd = os.open(Path(base) / name, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)


def reply(binary=b"", **value):
    response = json.dumps(value).encode()
    sys.stdout.buffer.write(struct.pack("<I", len(response)) + response)
    sys.stdout.buffer.write(binary)
    sys.stdout.buffer.flush()


def main():
    reader = sys.stdin.buffer
    writer = None
    while lengths := reader.read(8):
        try:
            header_len, data_len = struct.unpack("<II", lengths)
            command = json.loads(reader.read(header_len))
            payload = reader.read(data_len)
            require(len(payload) == data_len, "incomplete worker frame")
            result = {}
            match command["command"]:
                case "open":
                    writer = MeasurementSet(command["path"], command["manifest"], geometry)
                case "geometry":
                    if command.get("cpu") is not None:
                        os.sched_setaffinity(0, {command["cpu"]})
                    geometry = Geometry(command["contract"], command["write_ms"])
                    result["info"] = geometry.info
                case "project":
                    _, _, _, uvw, predicted = geometry.project(command["first"], command["last"], json.loads(payload))
                    result.update(binary=uvw.astype("<f8", copy=False).tobytes(), predicted=predicted)
                case "row":
                    writer.row(payload, command["rejected"], command["export"])
                    result["committed"] = True
                case "event":
                    writer.event(payload)
                case "seal":
                    writer.seal(command["end_sample0"], command["result"])
                case _:
                    raise ValueError("unknown MS worker command")
            reply(ok=True, **result)
            if command["command"] == "seal":
                return
        except Exception as error:
            reply(ok=False, error=str(error)[:800])
            return


if __name__ == "__main__":
    main()
