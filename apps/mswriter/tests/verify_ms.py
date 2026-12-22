"""Independent reader for the two-window loopback fixture."""
import json
import sys

import numpy as np
from casacore import tables

path = sys.argv[1]
with tables.table(path, ack=False) as ms:
    assert ms.nrows() == 12
    assert ms.getkeyword("MS_VERSION") == 2.0
    assert ms.getkeyword("XENGINE_UTC_ORIGIN") == sys.argv[2]
    assert ms.getkeyword("XENGINE_COMMITTED_PRODUCTS") == "2"
    assert "pinned IERS-A" in ms.getkeyword("XENGINE_UVW_MODEL")
    assert json.loads(ms.getkeyword("XENGINE_RECORDING_RESULT"))["acquisition_result"] == "FAIL"
    direction = ms.getcolkeywords("UVW")["MEASINFO"]
    assert direction["Ref"] == "ICRS"
    time = ms.getcol("TIME")
    mids = ms.getcol("TIME_CENTROID")
    uvw = ms.getcol("UVW")
    assert np.all(uvw[ms.getcol("ANTENNA1") == ms.getcol("ANTENNA2")] == 0)
    # East/west baseline length is preserved by changing Earth orientation.
    assert np.allclose(np.linalg.norm(uvw[[1, 4, 7, 10]], axis=1), 100)
    # Independent first-order projection for a 100-m east baseline at lon=0.
    day = 1_700_000_000 / 86400 + 2440587.5 - 2451545.0
    gmst = np.deg2rad((280.46061837 + 360.98564736629 * day) % 360)
    angle = np.pi / 2 - gmst
    assert np.allclose(uvw[1], 100 * np.array([np.cos(angle), 0, np.sin(angle)]), atol=1.0)
    assert np.allclose(time[:6], (40_587 * 86400 + 1_700_000_000) + (2 * 4096 / 320_000_000), rtol=0, atol=1e-6)
    assert mids[7] > time[7]  # SPW 0 drops the first Y spectrum of the second product.
    assert mids[10] == time[10]
    assert ms.getcol("FIELD_ID").tolist() == [0] * 6 + [1] * 6
    assert ms.getcell("FLAG_CATEGORY",1)[1,7,:].tolist()==[False,True,False,False]
    assert ms.getcell("FLAG",1)[7,1] and ms.getcell("WEIGHT_SPECTRUM",1)[7,1]==0
    assert ms.getcell("FLAG_CATEGORY",1)[1,8,:].tolist()==[True,False,True,False]
    assert ms.getcell("FLAG_CATEGORY",1)[1,9,:].all()
    cross = ms.getcell("DATA", 1)
    # AX times conj(BY) is -6j even though that input pair is reversed on the X axis.
    assert cross.shape == (256, 4)
    assert (cross[:, 0] == 12).all() and (cross[:, 1] == -6j).all()
    assert (ms.getcell("XENGINE_SUM_IM", 7)[:, 1] == -12).all()
    assert (ms.getcell("XENGINE_VALID_COUNT", 7)[:, 1] == 2).all()
    assert (ms.getcell("FLAG", 7)[:, 1]).all()
    assert (ms.getcell("WEIGHT_SPECTRUM", 7)[:, 1] == 0).all()
    assert (ms.getcell("WEIGHT_SPECTRUM", 10)[:, 1] == 3).all()
    with tables.table(ms.getkeyword("XENGINE_PROVENANCE"), ack=False) as provenance:
        assert list(provenance.getcol("KIND")) == ["product", "event", "product"]
        assert json.loads(provenance.getcell("JSON", 2))["valid_runs"][0]["block"] == 15
    with tables.table(ms.getkeyword("SPECTRAL_WINDOW"), ack=False) as spw:
        assert list(spw.getcol("NAME")) == ["SPEC_BLOCK_15", "SPEC_BLOCK_0"]
        assert spw.getcell("CHAN_FREQ", 0)[0] == 180e6
        assert spw.getcell("CHAN_FREQ", 1)[0] == 200e6
    with tables.table(ms.getkeyword("POLARIZATION"), ack=False) as pol:
        assert pol.getcell("CORR_TYPE", 0).tolist() == [9, 10, 11, 12]
