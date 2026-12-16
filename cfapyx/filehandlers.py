import logging
import threading

import fsspec
import netCDF4
import numpy as np
import pyfive
from xarray.backends.locks import (
    HDF5_LOCK,
    NETCDFC_LOCK,
    SerializableLock,
    combine_locks,
)

from cfapyx.utils import logstream

logger = logging.getLogger(__name__)

logger.addHandler(logstream)
logger.propagate = False

NETCDF4_LOCK = combine_locks([NETCDFC_LOCK, HDF5_LOCK])
GLOBAL_LOCK = NETCDF4_LOCK
REMOTE_LOCK = SerializableLock()

# Global filesystem
fs = fsspec.filesystem("http")


class NumpyDatasetHandler:
    def __init__(
        self,
        filename: str,
        address: str,
        dtype: object,
        named_dims: tuple,
        extents: list | None = None,
        remote: bool = False,
        max_request_block: int | None = None,
        batch_request_size: int | None = None,
        lock=None,
    ):
        """
        Wrapper method for opening
        """

        self.max_request_block = max_request_block
        self.batch_request_size = batch_request_size or 100

        self.filename = filename
        self.address = address
        self.dtype = dtype
        self.extents = extents

        self.named_dims = named_dims

        self.units = None
        self._array = None

        if not remote:
            active_lock = GLOBAL_LOCK if lock is None else lock
            logger.debug("ENTER" + threading.current_thread().name + filename)

            with active_lock:
                self.open_netcdf4()

            logger.debug("EXIT" + threading.current_thread().name + filename)

        else:
            active_lock = REMOTE_LOCK if lock is None else lock
            logger.info("Using pyfive for remote HDF5 file (NetCDF3 not supported)")
            with active_lock:
                self.open_pyfive()

    def __array__(self, *args, **kwargs):
        """Extract numpy array already held"""
        return self._array.__array__(*args, **kwargs)

    def open_netcdf4(self):

        ds = netCDF4.Dataset(self.filename)
        try:
            # Apply variable
            if "/" in self.address:
                addr = self.address.split("/")
                group = "/".join(addr[1:-1])
                varname = addr[-1]

                array = ds.groups[group][varname]
            else:
                array = ds[self.address]

            if hasattr(array, "units"):
                self.units = array.units

            array = array[tuple(self.extents[-1])]

            var = np.array(array, dtype=self.dtype)
        finally:
            ds.close()

        self._array = var

    def open_pyfive(self):

        with fs.open(self.filename, "rb") as fh:
            # Coming with new pyfive version

            try:
                ds = pyfive.File(
                    fh,
                    max_request_block=self.max_request_block,
                    batch_request_size=self.batch_request_size,
                )
            except pyfive.core.InvalidHDF5File:
                raise ValueError(
                    "Remote access unavailable for non-HDF5 files. "
                    "(NetCDF3 not supported)"
                )

            try:
                # Apply variable
                if "/" in self.address:
                    addr = self.address.split("/")
                    array = ds[addr[1]]
                    for g in addr[2:]:
                        array = array[g]
                else:
                    array = ds[self.address]

                # Correct handling of units
                if hasattr(array, "attrs"):
                    if "units" in array.attrs:
                        self.units = str(np.array(array.attrs.get("units"), dtype=str))

                # Apply last extent - concatenated by xarray LazilyIndexedArray
                var = np.array(array[tuple(self.extents[-1])], dtype=self.dtype)
            finally:
                ds.close()

            self._array = var
