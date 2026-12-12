"""Small synthetic casacore round trip; no receiver or hardware control."""
import copy
import importlib.util
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
import numpy as np
from casacore import tables

module_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parents[1] / 'python/measurement_set.py'
spec = importlib.util.spec_from_file_location('measurement_set', module_path)
ms = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ms)


def fixture():
    return {'node_id': 'synthetic-fixture', 'sample_rate_hz': 320000000, 'fft_length': 4096,
        'center_hz': 200000000, 'start_sample0': '0', 'end_sample0': str(4 * 4096), 'time_kind': 'simulated',
        'boards': [{'board_id': 1, 'local_anchor_sample0': '0', 'common_anchor_sample0': '0'}],
        'inputs': [{'id': i, 'board_id': 1, 'board_input': i, 'antenna': name, 'polarization': 'X'} for i, name in enumerate(['A', 'B'])],
        'assignments': [{'node_id': 'synthetic-fixture', 'blocks': [0]}],
        'science': {'visibility_phase_center': {'direction': {'frame': 'altaz', 'az_deg': 180, 'el_deg': 45},
                     'revision_id': '1', 'compensation': 'fixed_azel'},
            'metadata': {'ms': {'project': 'scan-project', 'observer': 'operator', 'telescope_name': 'Lab', 'field_name': 'south-scan'}},
            'model': {'board_times': [{'board_id': 1, 'time': {'kind': 'simulated', 'anchor_sample0': '0',
                       'anchor_tai_ns': '1700000037000000000'}}]},
            'environment': {'array': {'origin': {'longitude_deg': 116, 'latitude_deg': 40, 'height_m': 50},
                'antennas': [{'id': 'A', 'enu_m': [0, 0, 0]}, {'id': 'B', 'enu_m': [15, 0, 0]}]}}}}


class Configuration(unittest.TestCase):
    def test_metadata_and_horizon_phase_center_are_written_to_real_ms(self):
        contract = fixture()
        geometry = ms.Geometry(contract)
        first = geometry.icrs(geometry.phase[0], 0, 0)
        later = geometry.icrs(geometry.phase[0], 320000000, 0)
        self.assertGreater(abs(later[0] - first[0]), 1e-6)
        with tempfile.TemporaryDirectory(prefix='ms-config-synthetic-') as root:
            path = Path(root) / 'fixture.ms'
            writer = ms.MeasurementSet(path, {'contract': contract})
            metadata = json.dumps({'visibility_phase_center': contract['science']['visibility_phase_center'],
                'valid_runs': [{'block': 0, 'first_sample0': '0', 'spectra': 4, 'valid_inputs': [True, True],
                                'contexts': [{'model_tag': '1'}]}]}).encode()
            cells = 256 * 3
            payload = (struct.pack('<QQQI', 0, 4 * 4096, 0, len(metadata))
                + np.zeros(cells * 2, '<i8').tobytes() + np.full(cells, 4, '<u8').tobytes()
                + np.zeros(cells, '<u4').tobytes() + metadata)
            writer.row(payload)
            writer.seal(str(4 * 4096), {'data_origin': 'synthetic', 'science_qualification': 'not_assessed'})
            with tables.table(str(path), ack=False) as table:
                self.assertEqual(table.nrows(), 3)
                self.assertAlmostEqual(np.linalg.norm(table.getcell('UVW', 1)), 15, places=8)
                with tables.table(table.getkeyword('OBSERVATION'), ack=False) as observation:
                    self.assertEqual(observation.getcell('PROJECT', 0), 'scan-project')
                    self.assertEqual(observation.getcell('OBSERVER', 0), 'operator')
                    self.assertEqual(observation.getcell('TELESCOPE_NAME', 0), 'Lab')
                with tables.table(table.getkeyword('FIELD'), ack=False) as field:
                    index = table.getcell('FIELD_ID', 1)
                    self.assertEqual(field.getcell('NAME', index), 'south-scan')
                    self.assertEqual(field.getcell('CODE', index), 'fixed_azel')
                    self.assertTrue(np.isfinite(field.getcell('PHASE_DIR', index)).all())

    def test_zero_compensation_rebased_utc_uses_both_board_anchors(self):
        contract = fixture()
        contract["time_kind"] = "relative"
        contract["boards"].append(dict(contract["boards"][0], board_id=130))
        science = contract["science"]
        science["visibility_phase_center"]["compensation"] = "off"
        science["environment"]["sky_time"] = {"source": "system_pps"}
        science["raw_sample0_offsets"] = {"1": "1600000000", "130": "2000000000"}
        sky = science["sky_time"] = {"source": "system_pps", "mapping_id": "1797101584233490577",
            "boards": {key: {"anchor_utc_ns": "1700000000000000000",
                             "anchor_raw_sample0": str(int(offset) - 320000000),
                             "utc_label_source": "synchronized_system_clock"}
                       for key, offset in science["raw_sample0_offsets"].items()}}
        geom = ms.Geometry(contract)
        self.assertEqual(geom.utc_origin, "system_pps")
        self.assertEqual(geom.anchor_sample, -320000000)
        self.assertAlmostEqual(geom.utc_day(0, 0), 40587 + 1700000001 / 86400, places=9)
        sky["boards"]["130"]["anchor_utc_ns"] = "1700000001000000000"
        with self.assertRaisesRegex(ValueError, "disagree"):
            ms.Geometry(contract)
        del science["raw_sample0_offsets"]["130"]
        with self.assertRaisesRegex(ValueError, "offset"):
            ms.Geometry(contract)
        del science["sky_time"]
        with self.assertRaisesRegex(ValueError, "UTC"):
            ms.Geometry(contract)

    def test_ms_rejects_missing_absolute_time_or_direction(self):
        contract = fixture();contract['time_kind'] = 'relative'
        with self.assertRaisesRegex(ValueError, 'UTC'):ms.Geometry(contract)
        contract = fixture();contract['science']['visibility_phase_center']['direction'] = None
        with self.assertRaisesRegex(ValueError, 'phase center'):ms.Geometry(contract)

    def test_ms_settings_are_validated_before_open(self):
        contract = fixture();contract['science']['metadata']['ms']['project'] = 'x' * 129
        with self.assertRaisesRegex(ValueError, '128'):ms.Geometry(contract)
        contract = fixture();contract['science']['metadata']['ms']['path'] = '/tmp/arbitrary'
        with self.assertRaisesRegex(ValueError, 'unknown'):ms.Geometry(contract)


if __name__ == '__main__':unittest.main(argv=[sys.argv[0]], verbosity=2)
