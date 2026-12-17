import os
import tempfile
from contextlib import nullcontext

import xarray as xr

from cfapyx import CFANetCDF, set_verbose
from cfapyx.tests.data import fetch_rain_fragments

set_verbose(2)


class TestCFAWrite:
    def test_cfa_write(self, rain_fragments=None, tmp_path=None):
        cache_dir, _ = (
            rain_fragments if rain_fragments is not None else fetch_rain_fragments()
        )
        filepattern = os.path.join(cache_dir, "rain", "example*.nc")

        ds = CFANetCDF(filepattern, concat_msg="ThisIsATests")

        ds.create(
            updates={"test_name": "alpha", "test_remove": "not removed"},
            removals={"test_remove"},
        )

        assert ds.agg_dims == ("time",)
        assert ds.coord_dims == ("time", "latitude", "longitude")
        assert ds.pure_dims == ()
        assert ds.aggregated_vars == ("p",)
        assert ds.identical_vars == ()
        assert ds.scalar_vars == ()

        out_ctx = (
            nullcontext(str(tmp_path))
            if tmp_path is not None
            else tempfile.TemporaryDirectory()
        )
        with out_ctx as out_dir:
            out_file = os.path.join(out_dir, "testrain.nca")
            ds.write(out_file)

            print("Integration tests: Write - complete")

            # Local testing: Add CFAPyX before tests
            try:
                xr_ds = xr.open_dataset(out_file, engine="CFA")
            except Exception as err:
                assert isinstance(err, ImportError)
                print("Integration tests: Read(pure) - skipped")
                return

            try:
                assert hasattr(xr_ds, "attrs")
                assert xr_ds.attrs["test_name"] == "alpha"
                assert "test_remove" not in xr_ds.attrs

                ## Test global dataset
                assert not hasattr(xr_ds, "address")
                assert not hasattr(xr_ds, "shape")
                assert not hasattr(xr_ds, "location")

                assert "p" in xr_ds
                assert xr_ds["p"].shape == (20, 180, 360)

                # Using selection with lat/lon values NOT index values
                p_sel = xr_ds["p"].isel(
                    time=slice(0, 3),
                    latitude=slice(140, 145),
                    longitude=slice(90, 100),
                )

                assert p_sel.shape == (3, 5, 10)
                assert not hasattr(p_sel, "aggregated_data")
                assert not hasattr(p_sel, "aggregated_dimensions")
                p_mean = p_sel.mean(dim="time")

                assert p_mean.shape == (5, 10)
                assert abs(p_mean[0][0].to_numpy() - 0.635366) < 0.01, (
                    "Pure Data Invalid"
                )

                p_value = p_sel.mean()

                assert p_value.shape == ()
                assert abs(p_value.to_numpy() - 0.511954) < 0.01, "Pure Data Invalid"
            finally:
                xr_ds.close()

            print("Integration tests: Write-Read(pure) - complete")


if __name__ == "__main__":
    TestCFAWrite().test_cfa_write()
