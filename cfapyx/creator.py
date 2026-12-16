__author__ = "Daniel Westwood"
__contact__ = "daniel.westwood@stfc.ac.uk"
__copyright__ = "Copyright 2024 United Kingdom Research and Innovation"

import glob
import logging

import netCDF4
import numpy as np

from cfapyx.utils import conform_data_to_units, logstream

logger = logging.getLogger(__name__)

logger.addHandler(logstream)
logger.propagate = False

CONCAT_MSG = "See individual datasets for more information."


class CFACreateMixin:
    """
    Mixin class for ``Create`` methods for a CFA-netCDF dataset.
    """

    def _first_pass(
        self, agg_dims: list = None, concat_attributes: list = None
    ) -> tuple:
        """
        Perform a first pass across all provided files. Extracts the global
        attributes and information on all variables and dimensions into
        separate python dictionaries. Also collects the set of files arranged
        by aggregated dimension coordinates, to be used later in constructing
        the CFA ``fragment_uris`` properties.
        """

        logger.info("Performing first pass on the set of files.")

        concat_attributes = concat_attributes or []

        arranged_files = {}
        var_info = None
        dim_info = None
        global_attrs = None

        prime_units = {}
        prime_calendars = {}

        global_concats = {}

        ## First Pass - Determine dimensions
        for x, file in enumerate(self.files):
            is_aggregated = False
            logger.info(f"First pass: File {x + 1}/{len(self.files)}")

            with self._call_file(file) as ds:
                if len(file) == 1:
                    file = file[0]

                all_dims = ds.dimensions.keys()
                all_vars = ds.variables.keys()

                # Determine if standard aggregation or fragment extension
                for v in all_vars:
                    if hasattr(ds[v], "aggregated_dimensions"):
                        is_aggregated = True
                        if self.agg_extend is None:
                            self.agg_extend = True
                        elif not self.agg_extend:
                            raise ValueError(
                                "Mixed file types not allowed. Can only extend"
                                " fragment sets or aggregation sets."
                            )

                coord_variables = []
                pure_dimensions = []
                variables = []

                ## Sort dimension/variable types - switch to dict with types?
                for d in all_dims:
                    if d in all_vars:
                        coord_variables.append(d)
                    else:
                        pure_dimensions.append(d)

                for v in all_vars:
                    if v not in all_dims:
                        variables.append(v)

                if not dim_info:
                    dim_info = {d: {} for d in all_dims}
                if not var_info:
                    var_info = {v: {} for v in variables}

                # Should be consistent across fragments or aggregation files
                logger.info(f"Coordinate variables: {coord_variables}")
                logger.info(f"Pure dimensions: {pure_dimensions}")
                logger.info(f"Variables: {variables}")

                if var_info:
                    if len(set(variables) ^ set(var_info.keys())) != 0:
                        raise ValueError(
                            "Differing numbers of variables across the fragment files "
                            "is not currently supported."
                        )

                ## Accumulate global attributes
                ncattrs = {}
                for attr in ds.ncattrs():
                    ncattrs[attr] = ds.getncattr(attr)
                global_attrs, _, global_concats = self._accumulate_attrs(
                    global_attrs, ncattrs, global_concats
                )

                ## Accumulate dimension info
                fcoord = []
                first_time = x == 0
                for d in all_dims:
                    if dim_info[d] == {} and not first_time:
                        raise ValueError(
                            f'Files contain differing numbers of dimensions. "{d}"'
                            "appears to not be present in all files."
                        )

                    new_info, arr_components = self._collect_dim_info(
                        ds,
                        d,
                        pure_dimensions,
                        coord_variables,
                        agg_dims=agg_dims,
                        first_time=first_time,
                        prime_unit=prime_units.get(d, None),
                        prime_calendar=prime_calendars.get(d, None),
                    )

                    if new_info["type"] == "coord":
                        # Only coordinate dimensions can have attributes
                        dim_info = self._update_info(ds[d], dim_info, new_info)
                        if is_aggregated:
                            if "sizes" not in dim_info[d]:
                                dim_info[d]["sizes"] = []
                            if "starts" not in dim_info[d]:
                                dim_info[d]["starts"] = []
                            # dim_info[d]['sizes'].append(arr_components['sizes'])
                            # This is to prevent the line 141 below triggering again.
                            # dim_info[d]['starts'].append(arr_components['starts'])
                    else:
                        if is_aggregated and (
                            dim_info[d] != {} or isinstance(dim_info[d], list)
                        ):
                            if not isinstance(dim_info[d], list):
                                dim_info[d] = [dim_info[d]]
                            dim_info[d].append(new_info)
                        else:
                            dim_info[d] = new_info

                    if arr_components is not None:
                        if first_time:
                            prime_units[d] = None
                            prime_calendars[d] = None
                            if hasattr(ds[d], "units"):
                                prime_units[d] = ds[d].units

                            if hasattr(ds[d], "calendar"):
                                prime_calendars[d] = ds[d].calendar

                            for attr in arr_components.keys():
                                dim_info[d][attr] = [arr_components[attr]]
                        else:
                            if arr_components["starts"] not in dim_info[d]["starts"]:
                                dim_info[d]["starts"] += [arr_components["starts"]]
                                dim_info[d]["sizes"] += [arr_components["sizes"]]
                                dim_info[d]["arrays"] += [arr_components["arrays"]]

                        fcoord.append(arr_components["starts"].item())

            ## Accumulate var_info
            for v in variables:
                try:
                    fill = ds[v].get_fill_value()
                except Exception as e:
                    logger.info(f"Encountered error: {e} - using None for fill value")
                    fill = None

                vdims = []
                for d in ds[v].dimensions:  # Preserving the dimensions per variable
                    if d in coord_variables:
                        vdims.append(d)

                new_info = {
                    "dtype": np.dtype(ds[v].dtype),
                    "dims": tuple(ds[v].dimensions),
                    "cdims": vdims,
                    "identifiers": v,  # Or match with replacement,
                    "_FillValue": fill,
                }

                if is_aggregated:
                    # Special handling for extraction of string variables
                    # Easier to keep numpy arrays separate if they are wrapped in lists
                    if ds[v].size == 1:
                        new_info["arr"] = [np.array(ds[v][0], dtype=ds[v].dtype)]
                    else:
                        new_info["arr"] = [np.array(list(ds[v]), dtype=ds[v].dtype)]

                var_info = self._update_info(ds[v], var_info, new_info)

            # No variables in current file are aggregations
            if self.agg_extend is None and not is_aggregated:
                self.agg_extend = is_aggregated

            # Any variables in current file are aggregated, while previous
            # files were not.
            if self.agg_extend != is_aggregated:
                raise ValueError(
                    "Mixed file types not allowed. Can only extend"
                    " fragment sets or aggregation sets."
                )

            arranged_files[tuple(fcoord)] = file

        for d, units in prime_units.items():
            if "attrs" not in dim_info[d]:
                dim_info[d]["attrs"] = {}

            if units is not None:
                dim_info[d]["attrs"].update({"units": units})

        for d, calendar in prime_calendars.items():
            if "attrs" not in dim_info[d]:
                dim_info[d]["attrs"] = {}

            if calendar is not None:
                dim_info[d]["attrs"].update({"calendar": calendar})

        for concat_a in concat_attributes:
            if "." in concat_a:
                concat_src, concat_attr = concat_a.split(".")
            else:
                concat_src = "global"
                concat_attr = concat_a

            if concat_src == "global":
                if concat_attr in global_attrs:
                    global_attrs[concat_attr] = CONCAT_MSG
                continue

            if concat_src in dim_info:
                if "concat" not in dim_info[concat_src]:
                    continue
                if concat_attr not in dim_info[concat_src]["concat"]:
                    continue
                dim_info[concat_src]["attrs"][concat_attr] = CONCAT_MSG

            if concat_src in var_info:
                if "concat" not in var_info[concat_src]:
                    continue
                if concat_attr not in var_info[concat_src]["concat"]:
                    continue
                var_info[concat_src]["attrs"][concat_attr] = CONCAT_MSG

        return arranged_files, global_attrs, var_info, dim_info

    def _second_pass(self, var_info: dict, non_aggregated: list) -> dict:
        """
        Second pass through a subset of the files (2) to collect non-aggregated
        variables which will be stored in the CFA file.
        """

        logger.info("Performing a second pass on a subset of files.")

        second_set = self.files[:2]
        for x, file in enumerate(second_set):
            logger.info(f"Second pass: File {x + 1}/{len(self.files)}")

            ds = self._call_file(file)  # Typically have to do this twice.

            for v in non_aggregated:
                new_values = np.array(ds.variables[v])

                if "data" not in var_info[v]:
                    var_info[v]["data"] = new_values
                else:
                    if not np.array_equal(new_values, var_info[v]["data"]):
                        raise ValueError(
                            f'Non-aggregated variable "{v}" differs between sample '
                            "files."
                        )
        return var_info

    def _collect_dim_info(
        self,
        ds,
        d: str,
        pure_dimensions: list,
        coord_variables: list,
        agg_dims: list = None,
        first_time: bool = False,
        prime_unit: str | None = None,
        prime_calendar: str | None = None,
    ):
        """
        Collect new info about each dimension. The collected attributes
        depend mostly on if the dimension is ``pure`` (i.e not a coordinate
        variable) or if it is a coordinate variable. Aggregated dimensions require
        collection of all array sequences that have a different ``start`` value.
        If the aggregation dimensions are known, we do not have to collect arrays
        from each file from non-aggregated dimensions."""

        arr_components = None

        if first_time:
            agg_dims = coord_variables
        else:
            if agg_dims is None or agg_dims == []:
                agg_dims = coord_variables

        # Basic pure dimension information
        if d in pure_dimensions:
            new_info = {
                "size": ds.dimensions[d].size,
                "type": "pure",
                "f_size": 1,
            }
            return new_info, arr_components

        # Basic non-pure dimension information
        new_info = {
            "size": None,
            "type": "coord",
            "dtype": ds[d].dtype,
            "f_size": None,
        }

        if d not in agg_dims:
            return new_info, arr_components

        # Aggregated dimension information (starts/ends)
        array = np.array(list(ds[d]), dtype=ds[d].dtype)

        if prime_unit is not None:
            if ds[d].units != prime_unit:
                logger.debug(f'Conforming units from "{ds[d].units}" to "{prime_unit}"')

                array = conform_data_to_units(
                    array,
                    ds[d].units,
                    prime_unit,
                    old_calendar=getattr(ds[d], "calendar", None),
                    new_calendar=prime_calendar,
                )

        start = array[0]
        size = len(array)

        arr_components = {
            "sizes": size,
            "starts": start,
            "arrays": array,
        }

        return new_info, arr_components

    def _update_info(self, ncattr_obj, info: dict, new_info: dict) -> dict:
        """
        Update the information for a variable/dimension based on the
        current dataset. Certain properties are collected in lists while
        others are explicitly defined and should be equal across all files.
        Others still may differ across files, in which case the ``concat_msg``
        is applied which usually indicates to inspect individual files for
        the correct value.
        """
        dtype_override = None

        id = ncattr_obj.name
        logger.debug(f"Concatenating information for {id}")

        attrs = {}
        if hasattr(ncattr_obj, "ncattrs"):
            for attr in ncattr_obj.ncattrs():
                attrs[attr] = ncattr_obj.getncattr(attr)

        if info[id] != {}:
            concats = info[id].get("concats", {})

            info[id]["attrs"], dtype_override, concats = self._accumulate_attrs(
                info[id]["attrs"], attrs, concats
            )
            if concats:
                info[id]["concats"] = concats

            for attr, value in new_info.items():
                if attr == "arr":
                    if "arr" not in info[id]:
                        info[id]["arr"] = []
                    info[id]["arr"] += value
                elif value != info[id][attr]:
                    if np.isnan(value) and np.isnan(info[id][attr]):
                        pass
                    else:
                        raise ValueError(
                            f'Info not matching between files for "{id}": "{attr}"'
                        )
        else:
            info[id] = new_info
            info[id]["attrs"] = attrs

        if dtype_override is not None:
            self.dtype_overrides[id] = dtype_override

        return info

    def _arrange_dimensions(self, dim_info: dict, agg_dims: list = None) -> dict:
        """
        Arrange the aggregation dimensions by ordering the
        start values collected from each file. Dimension arrays are
        aggregated to a single array once properly ordered, and the sizes
        fragments in each dimension are recorded in the ``dim_info``.
        """

        logger.info("Performing aggregated dimension sorting")

        ## Arrange Aggregation Dimensions
        aggregation_dims = []
        for cd, info in dim_info.items():
            if "starts" not in info:
                continue

            starts = info["starts"]  # Needed later
            arrays = info.pop("arrays")
            sizes = info["sizes"]

            dim_info[cd]["f_size"] = len(starts)

            if len(starts) == 1:
                cdimarr = arrays[0]
                ndimsizes = (sizes[0],)
                nstarts = starts[0]

            else:
                ## Still here means the dimension requires aggregation.
                aggregation_dims.append(cd)

                narr = np.array(starts)
                arr = narr.astype(np.float64)
                sort = np.argsort(arr)

                cdimarr = None
                nds, nstarts = [], []
                for s in sort:
                    if cdimarr is None:
                        cdimarr = np.array(arrays[s])
                    else:
                        cdimarr = np.concatenate((cdimarr, np.array(arrays[s])))

                    nds.append(sizes[s])
                    nstarts.append(starts[s])

                ndimsizes = tuple(nds)  # Removed np.array here

            info["size"] = cdimarr.size
            info["array"] = cdimarr
            info["sizes"] = ndimsizes

            # Reorder starts like with sizes
            info["starts"] = nstarts

        if agg_dims is not None:
            if len(agg_dims) != len(aggregation_dims):
                raise ValueError(
                    "Found fewer aggregation dims than user provided value."
                    f"User defined: ({list(agg_dims)})"
                    f"Derived: ({list(aggregation_dims)})"
                )

        return dim_info, aggregation_dims

    def _assemble_location(self, arranged_files: dict, dim_info: dict) -> dict:
        """
        Assemble the base CFA ``fragment_uris`` from which all the
        locations for different variables are derived. Locations are defined
        by the number of dimensions, and follow the same pattern for definition
        as the ``fragment_map``. The combinations of dimensions that
        require their own ``uris`` and ``map`` are recorded in ``cdim_opts``.
        """

        logger.debug("Assembling the uris variable")

        # Define the location space - same for everything at this stage.
        location_space = tuple(i for i in self.fragment_space if i > 1)
        if self.max_files > 1:
            location_space = location_space + (self.max_files,)

        # Assemble the set of named dims
        named_cdims = [k for k, v in dim_info.items() if v["type"] == "coord"]

        # Initialise empty location container
        location = np.empty(location_space, dtype=f"<U{len(self.longest_filename)}")

        # Map collected coords to proper place for location.
        for coord in arranged_files.keys():
            new_coord = []
            for x, c in enumerate(coord):
                # Only calculate the fragmented dimensions in location space.

                if dim_info[named_cdims[x]]["f_size"] > 1:
                    new_coord.append(dim_info[named_cdims[x]]["starts"].index(c))

            if not new_coord:
                raise ValueError(
                    "Unable to map location coords, "
                    "coordinate dimensions are not fragmented"
                )

            location[tuple(new_coord)] = arranged_files[coord]

        return location

    def _apply_agg_dims(self, var_info, agg_dims):
        for var, meta in var_info.items():
            aggs = []

            if "cdims" not in meta:
                continue

            for cd in meta["cdims"]:
                if cd in agg_dims:
                    aggs.append(cd)

            if aggs:
                var_info[var]["adims"] = tuple(aggs)

        return var_info

    def _determine_non_aggregated(self, var_info: dict, agg_dims: list) -> list:
        """
        Determine non-aggregated variables present in the fragment files.
        Non-aggregated variables are equivalent to the ``identical variables``
        from kerchunk jargon. If the non-aggregated variables are later found
        to vary across the fragment files, an error will be raised.
        """

        non_aggregated = []
        for var, info in var_info.items():
            if not (set(info["cdims"]) & set(agg_dims)):
                logger.info(
                    "Second pass required to extract non-aggregated variable values"
                )
                non_aggregated.append(var)

        logger.debug(f"Non-aggregated variables: {tuple(non_aggregated)}")
        return non_aggregated

    def _determine_size_opts(self, var_info: dict, agg_dims: list) -> list:
        """
        Determine the combinations of dimensions from the information
        around each variable. Each combination requires a different
        ``uris`` and ``map`` fragment array variable in the final
        CFA-netCDF file.
        """

        cdimopts = []
        for v in var_info.values():
            cds = v["dims"]

            if set(agg_dims) & set(cds):
                if cds and cds not in cdimopts:
                    cdimopts.append(cds)

        logger.debug(f"Determined {len(cdimopts)} size options:")
        for c in cdimopts:
            logger.debug(f" - {tuple(c)}")
        return cdimopts

    def _accumulate_attrs(self, attrs: dict, ncattrs: dict, concats: dict) -> tuple:
        """
        Accumulate attributes from the new source and the existing set.
        Ignore fill value attributes as these are handled elsewhere.
        If attributes are not equal across files, the ``concat_msg`` is
        used to indicate where data users should seek out the source files
        for correct values.
        """

        dtype_override = None

        first_time = False
        if attrs is None:
            first_time = True
            attrs = {}

        for attr in ncattrs.keys():
            if attr == "_FillValue":
                continue

            # Collect dtype for override
            if attr == "scale_factor":
                attrs.pop("scale_factor", None)
                dtype_override = ncattrs[attr].dtype
                continue
            if attr == "add_offset":
                attrs.pop("add_offset", None)
                continue

            concat = False
            if attr not in attrs:
                if first_time:
                    attrs[attr] = ncattrs[attr]
                else:
                    logger.warning(
                        f'AttributeWarning: Attribute "{attr}" not present in all files'
                    )
                    concat = True
            else:
                concat = False
                if isinstance(ncattrs[attr], (np.ndarray, np.generic)):
                    if not np.array_equal(attrs[attr], ncattrs[attr]):
                        concat = True
                else:
                    try:
                        if attrs.get(attr) != ncattrs.get(attr):
                            concat = True
                        else:
                            attrs[attr] = ncattrs[attr]
                    except ValueError:
                        concat = True
                    # Typically numpy array comparisons fail here.

            if concat:
                concats[attr] = True
                if attr not in attrs:
                    attrs[attr] = []
                if not isinstance(attrs[attr], list):
                    attrs[attr] = [attrs[attr]]
                # Combine all in a list to concatenate later.
                attrs[attr].append(ncattrs[attr])

        return attrs, dtype_override, concats


class CFAWriteMixin:
    """
    Mixin class for ``Write`` methods for a CFA-netCDF dataset.
    """

    def _write_dimensions(self):
        """
        Write the collected dimensions in dim_info as new dimensions
        in the CFA-netCDF file. So-called ``pure`` dimensions which
        have no variable component (no array of values) are defined
        with size alone, whereas coordinate dimensions (coordinate
        variables) have an associated variable component. The so-called
        ``f-dims`` are also created here as the fragmented size of each
        coordinate dimension.

        Note: if a coordinate dimension is not fragmented, it still has
        an attributed f-dim, equal to 1.
        """

        f_dims = {}

        for dim, di in self.dim_info.items():
            f_size = di.get("f_size", None)
            dim_size = di["size"]

            real_part = self.ds.createDimension(dim, dim_size)

            if f_size is not None:
                _ = self.ds.createDimension(
                    f"f_{dim}",
                    f_size,
                )

            f_dims[f"f_{dim}"] = f_size

            if di["type"] == "coord":
                create_kwargs = {}
                if "_FillValue" in di["attrs"]:
                    create_kwargs["fill_value"] = di["attrs"].pop("_FillValue")
                axis_var = self.ds.createVariable(
                    dim,
                    di["dtype"],
                    (dim,),  # Link to coord dimension
                    **create_kwargs,
                )
                for k, v in di["attrs"].items():
                    axis_var.setncattr(k, v)

                axis_var[:] = di["array"]

            else:
                for k, v in di.get("attrs", {}).items():
                    real_part.setncattr(k, v)

        return f_dims

    def _write_variables(self):
        """
        Non-aggregated variables are defined exactly the same as in
        the fragment files, while aggregated variables contain
        ``aggregated_data`` and ``aggregated_dimensions`` attributes,
        which link to the fragment array variables.
        """

        for var, meta in self.var_info.items():
            if "adims" not in meta:
                _ = self._write_nonagg_variable(var, meta)
            else:
                agg_dims = " ".join(meta["dims"])

                num = None
                for n, opt in enumerate(self.cdim_opts):
                    if opt == meta["dims"]:
                        num = n

                if num is None:
                    raise ValueError("Dimension mismatch issue.")

                agg_data = " ".join(
                    [
                        f"uris: fragment_uris_{num}",
                        f"identifiers: fragment_identifiers_{var}",
                        f"map: fragment_map_{num}",
                    ]
                )

                _ = self._write_aggregated_variable(var, meta, agg_dims, agg_data)

    def _write_fragment_addresses(self):
        """
        Create a ``fragment_identifiers`` variable for each variable
        which is not dimension-less.
        """

        addrs = []
        for variable, meta in self.var_info.items():
            if "adims" not in meta:
                continue
            addr = self.ds.createVariable(
                f"fragment_identifiers_{variable}",
                str,
                (),
            )
            addr[:] = np.array(meta["identifiers"], dtype=str)
            addrs.append(addr)

    def _write_shape_dims(self, f_dims: dict, substitutions: dict | None = None):
        """
        Construct the shape and location dimensions for each
        combination of dimensions stored in ``cdim_opts``. This
        utilises the  so-called ``f-dims`` previously created
        for each coordinate dimension.
        """

        for x, opt in enumerate(self.cdim_opts):
            _ = self.ds.createDimension(
                f"map_{x}",
                len(opt),
            )

            vopt = tuple([f"f_{o}" for o in opt])

            if self.max_files > 1:
                vopt = vopt + ("versions",)

            location = self.ds.createVariable(
                f"fragment_uris_{x}",
                str,
                vopt,
            )

            vshape = []
            for opt in vopt:
                vshape.append(f_dims[opt])

            loc_data = np.reshape(self.location, vshape)

            location[(slice(0, None) for i in vopt)] = np.array(loc_data, dtype=str)

    def _write_fragment_shapes(self):
        """
        Construct the ``fragment_map`` variable part for each
        combination of dimensions stored in ``cdim_opts``. This
        utilises the ``map`` dimensions previously created.
        """

        def fill_empty(array, size):
            array = list(array)
            init_length = int(len(array))
            for x in range(size - init_length):
                array.append(0)
            return tuple(array)

        cdimlens = {
            d: len(meta["sizes"])
            for d, meta in self.dim_info.items()
            if meta["type"] == "coord"
        }

        for num, cdims in enumerate(self.cdim_opts):
            # opt is a tuple of the cdimensions for this set of instructions.

            largest = 0
            i_dim = ""

            for d in cdims:
                if d not in cdimlens:
                    continue
                if cdimlens[d] > largest:
                    largest = cdimlens[d]
                    i_dim = f"f_{d}"

            # Find the largest of the dimensions
            # Set dim_sizes accordingly
            shape_name = f"fragment_map_{num}"

            shapes = []

            for d in cdims:
                if "sizes" in self.dim_info[d]:
                    sizes = self.dim_info[d]["sizes"]
                else:
                    sizes = (self.dim_info[d]["size"],)
                shapes.append(fill_empty(sizes, largest))

            shape = self.ds.createVariable(
                shape_name,
                int,  # Type
                (f"map_{num}", i_dim),
            )

            shapes = np.array(shapes)
            shapes = np.ma.array(shapes, dtype=int, mask=(shapes == 0))
            shape[:, :] = shapes

    def _write_aggregated_variable(
        self, var: str, meta: dict, agg_dims: str, agg_data: str
    ):
        """
        Create the netCDF parameters required for an aggregated variable.

        Note: The dimensions and variables referenced in ``agg_data`` need to
        have already been defined for the dataset by this point.
        """

        dtype = meta["dtype"]
        if var in self.dtype_overrides:
            dtype = self.dtype_overrides[var]

        var_arr = self.ds.createVariable(
            var,
            dtype,
            (),
            fill_value=meta.pop("_FillValue", None),
        )

        for k, v in meta["attrs"].items():
            if k == "_FillValue":
                continue
            try:
                var_arr.setncattr(k, v)
            except Exception as err:
                logger.warning(f"Cannot set attribute - {k}: {v} for {var}")
                logger.warning(err)

        var_arr.aggregated_dimensions = agg_dims
        var_arr.aggregated_data = agg_data

    def _write_nonagg_variable(self, var: str, meta: dict):
        """
        Create a non-aggregated variable for the CFA-netCDF file.
        If this variable has some attributed data (which it should),
        the data is set for this variable in the new file."""

        dtype = meta["dtype"]
        if var in self.dtype_overrides:
            dtype = self.dtype_overrides[var]

        var_arr = self.ds.createVariable(
            var,
            dtype,
            meta["dims"],
            fill_value=meta.pop("_FillValue", None),
        )

        for k, v in meta["attrs"].items():
            if k == "_FillValue":
                continue
            try:
                var_arr.setncattr(k, v)
            except Exception as err:
                logger.warning(f"Cannot set attribute - {k}: {v} for {var}")
                logger.warning(err)

        if "data" in meta:
            if meta["dtype"] is str:
                var_arr[:] = np.array(meta["data"], dtype=meta["dtype"])
            else:
                var_arr[:] = meta["data"]


class CFANetCDF(CFACreateMixin, CFAWriteMixin):
    """
    CFA-netCDF file constructor class, enables creation and
    writing of new CF1.12 aggregations.
    """

    description = "The CFAPyX Constructor class, for creating new CFA-netCDF files."

    convention_version = "CF-1.12"

    def __init__(self, files: list, concat_msg: str = CONCAT_MSG):
        """
        Initialise this CFANetCDF instance with some basic values, and filter
        the provided set of files. A custom concat message can also be set
        here if needed."""

        self.agg_extend = None

        if isinstance(files, str):
            fileset = glob.glob(files)
            self.files = self._filter_files(fileset)
            if len(self.files) < 2:
                raise ValueError(
                    f"Unable to aggregate less than two files; found {len(self.files)}"
                    f' from pattern "{files}"'
                )
        else:
            self.files = self._filter_files(files)
            if len(self.files) < 2:
                raise ValueError(
                    f"Unable to aggregate less than two files; only {len(self.files)}"
                    f" files given."
                )

        self.longest_filename = ""

        self.global_attrs = None
        self.var_info = None
        self.dim_info = None

        self.fragment_space = None
        self.location = None
        self.cdim_opts = None

        self.dtype_overrides = {}

        self.concat_msg = concat_msg

        self.ds = None

    def create(
        self,
        updates: dict = None,
        removals: list = None,
        agg_dims: list = None,
        concat_attributes: list = None,
    ) -> None:
        """
        Perform the operations and passes needed to accumulate the set of
        variable/dimension info and attributes to then construct a CFA-netCDF
        file.

        Now able to specify attributes to concatenate rather than just collate to
        a list of values."""

        updates = updates or {}
        removals = removals or []

        # First pass collect info
        arranged_files, global_attrs, var_info, dim_info = self._first_pass(
            agg_dims=agg_dims, concat_attributes=concat_attributes
        )

        if self.agg_extend:
            self._extend(arranged_files, global_attrs, var_info, dim_info)
            return

        global_attrs, var_info, dim_info = self._apply_filters(
            updates, removals, global_attrs, var_info, dim_info
        )

        # Arrange aggregation dimensions
        dim_info, agg_dims = self._arrange_dimensions(dim_info, agg_dims=agg_dims)
        var_info = self._apply_agg_dims(var_info, agg_dims)

        # Determine size options and non-aggregated variables
        self.cdim_opts = self._determine_size_opts(var_info, agg_dims)
        non_aggregated = self._determine_non_aggregated(var_info, agg_dims)

        # Perform a second pass to collect non-aggregated variables if present.
        if len(non_aggregated) > 0:
            var_info = self._second_pass(var_info, non_aggregated)

        # Define the fragment space
        self.fragment_space = [v["f_size"] for v in dim_info.values() if "f_size" in v]

        # Assemble the location with correct dimensions
        location = self._assemble_location(arranged_files, dim_info)

        self.global_attrs = global_attrs
        self.dim_info = dim_info
        self.var_info = var_info
        self.location = location

    def write(
        self,
        outfile: str,
        substitutions: dict | None = None,
    ) -> None:
        """
        Use the accumulated dimension/variable info and attributes to
        construct a CFA-netCDF file."""

        if substitutions is not None:
            self._apply_substitutions(substitutions)

        self.ds = netCDF4.Dataset(outfile, mode="w", format="NETCDF4", maskandcale=True)

        # Default conventions written for CF aggregations
        self.ds.Conventions = self.convention_version

        # Populate global dimensions
        for attr, value in self.global_attrs.items():
            # Overrides defaults, needs extra handling.
            if attr == "Conventions":
                value = self.handle_conventions(value)
            self.ds.setncattr(attr, value)

        f_dims = self._write_dimensions()

        if self.max_files > 1:
            _ = self.ds.createDimension(
                "versions",
                self.max_files,
            )

            f_dims["versions"] = self.max_files

        if self.agg_extend:
            # Skip writing shapes

            self._write_variables()
            self.ds.close()
            return

        self._write_shape_dims(f_dims, substitutions)
        self._write_fragment_shapes()
        self._write_fragment_addresses()

        self._write_variables()

        self.ds.close()

    def handle_conventions(self, value) -> str:
        """
        Handle 'conventions' attribute according to CF Convention rules
        """
        delim = ","
        if "," in value:
            # Assume comma delimited
            conventions = value.split(",")
        elif " " in value:
            conventions = value.split(" ")
            delim = " "
        else:
            conventions = [value]

        updated_conventions = []
        for c in conventions:
            if "CF" not in c:
                updated_conventions.append(c)
                continue

            highest_conv = sorted(
                [  # Accounts for minor versions
                    ".".join(self.convention_version.split("-")[-1].split(".")[1:]),
                    ".".join(c.split("-")[-1].split(".")[1:]),
                ]
            )[0]
            updated_conventions.append(f"CF-1.{highest_conv}")
        return delim.join(updated_conventions)

    def _extend(
        self, arranged_files: tuple, global_attrs: dict, var_info: dict, dim_info: dict
    ):
        """
        Extend arranged files according to their coordinates.

        NOTE: Aggregation will be limited to dimensions that are already aggregated.
        i.e This feature will only work on files where aggregation dimensions are
        consistent (i.e extending dimensions).

        These functions must:
        - Identify the dimension(s) that are being extended and identify the affected
        variables.
        - Extend scalar dimensions `f_` if those dimensions are already greater than 1.
        - Identify the affected fragment constructors (map, uris) and extend along the
        extending dimensions.
        """
        st_dim_info = {}

        # Identify Extending dimensions
        ext_dims = []
        for d, info in dim_info.items():
            if not isinstance(info, list):
                # Coordinate variables are not collected into a list
                # Default value may be overridden by future construction

                # st_dim_info[d] = info
                # st_dim_info[d]['arrays'] = info['arrays'][0]
                continue

            if "f_" not in d:
                if d not in st_dim_info:
                    # Default value - reset using f_ numbers if needed
                    if isinstance(info, list):
                        if info[0]["size"] != info[-1]["size"]:
                            raise ValueError(
                                "Aggregation not possible for differing non-aggregated "
                                "values."
                            )
                        st_dim_info[d] = info[0]
                    else:
                        st_dim_info[d] = info
                    st_dim_info[d]["array"] = st_dim_info[d].get("arrays", None)

                if "map_" in d:
                    # Constructor dimension - don't add more f_dims
                    st_dim_info[d].pop("f_size")

                continue

            for fileinst in info:
                if fileinst["size"] != 1:
                    ext_dims.append(d)
                    break

            if d not in ext_dims:
                # Non extending aggregation dimension
                rd = d.split("_")[-1]

                # Skip coordinate dimensions here
                if not isinstance(dim_info[rd], dict):
                    if len(set([i["size"] for i in dim_info[rd]])) != 1:
                        raise ValueError(
                            f"Non-extending dimension {rd} differs in size between "
                            "files"
                        )
                    st_dim_info[rd] = dim_info[rd][0]
                else:
                    st_dim_info[rd] = dim_info[rd]
                    st_dim_info[rd]["array"] = st_dim_info[rd]["arrays"][0]
                    if len(set(dim_info[rd]["sizes"])) != 1:
                        raise ValueError(
                            f"Non-extending dimension {rd} differs in size between "
                            "files"
                        )
                    st_dim_info[rd]["size"] = dim_info[rd]["sizes"][0]
                st_dim_info[rd]["f_size"] = info[0]["size"]

        new_dim_sizes = {}
        for d in ext_dims:
            real_dim = d.split("_")[-1]
            new_dim_sizes[d] = sum([i["size"] for i in dim_info[d]])

            # Dim info transformations for writing
            st_dim_info[real_dim] = dim_info[real_dim]
            st_dim_info[real_dim]["f_size"] = new_dim_sizes[d]
            st_dim_info[real_dim]["size"] = sum(dim_info[real_dim]["sizes"])

            # Sort array components using index list
            sorted_a = [[] for a in dim_info[real_dim]["arrays"]]
            sorted_starts = np.argsort(dim_info[real_dim]["starts"])
            for x, a in enumerate(dim_info[real_dim]["arrays"]):
                sorted_a[sorted_starts[x]] = a

            array = np.concatenate(sorted_a, axis=0)

            st_dim_info[real_dim]["array"] = array

        sorted_dim_sizes = sorted(
            [(v, d) for d, v in new_dim_sizes.items()], key=lambda x: x[0]
        )

        orders = [np.argsort(dim_info[d.split("_")[-1]]["starts"]) for d in ext_dims]

        # Identify the affected fragment components
        extension_vars = []
        for v, info in var_info.items():
            extended = False
            for d in ext_dims:
                if d in info["dims"]:
                    extension_vars.append(v)

            if not extended:
                var_info[v]["data"] = var_info[v]["arr"][0]

        # Perform ordering/concatenation for fragment components
        for ev in extension_vars:
            # Sort array components using index list
            sorted_a = [[] for a in var_info[ev]["arr"]]
            for x, a in enumerate(var_info[ev]["arr"]):
                for nd in sorted_dim_sizes:
                    if nd[1] in var_info[ev]["dims"]:
                        dominant_dim = nd[1]
                        break

                sorted_a[orders[ext_dims.index(dominant_dim)][x]] = a

            # Assumes they have been sorted - not necessarily the case
            array = np.concatenate(
                sorted_a, axis=var_info[ev]["dims"].index(dominant_dim)
            )

            if "fragment_map_" in ev:
                array = np.ma.masked_values(array, var_info[ev]["_FillValue"])
                # Smooth paddings
                for i, row in enumerate(array):
                    premask = None
                    gap = False
                    for j, value in enumerate(row):
                        if premask is None and not np.ma.is_masked(value):
                            premask = value
                        elif np.ma.is_masked(value):
                            gap = True
                        elif not np.ma.is_masked(value) and gap:
                            if value == premask:
                                array[i][j] = np.ma.masked

            var_info[ev]["data"] = array

        # Writing part done as a second step as before.
        # Need to perform any transformations to get to that stage.

        # Define the fragment space
        self.fragment_space = [v["f_size"] for v in dim_info.values() if "f_size" in v]

        self.global_attrs = global_attrs
        self.dim_info = st_dim_info
        self.var_info = var_info

    def display_attrs(self):
        """
        Display the global attributes consolidated in the
        aggregation process.
        """
        print("Global Attributes:")
        _display_attrs(self.global_attrs)

    def display_variables(self):
        """
        Display the variables and some basic properties about each.
        """
        if not self.var_info:
            return

        for v, m in self.var_info.items():
            print(f"{v}: dtype={m['dtype']}, dimensions={m['dims']}")

    def display_dimensions(self):
        """
        Display the dimensions and some basic properties about each.
        """
        if not self.dim_info:
            return

        for d, m in self.dim_info.items():
            print(f"{d}: dtype={m['dtype']}, size={m['size']}", end="")
            if "f_size" in m:
                print(f", f_size={m['f_size']}")
            else:
                print()

    def display_variable(self, var):
        """
        Handler for displaying information about a variable
        """
        if not self.var_info:
            return ""
        if var not in self.var_info:
            return ""
        self._display_item(self.var_info[var])

    def display_dimension(self, dim):
        """
        Handler for displaying information about a variable
        """
        if not self.dim_info:
            return ""
        if dim not in self.dim_info:
            return ""
        self._display_item(self.dim_info[dim])

    def _display_item(self, keyset):
        """
        Display the information about a dimension/variable
        """
        for attr, value in keyset.items():
            if attr == "attrs":
                print("Attributes:")
                _display_attrs(value)
            else:
                print(f"{attr}: {value}")

    @property
    def agg_dims(self):
        """
        Display the aggregated dimensions identified on creation.
        """
        if not self.dim_info:
            return []

        agg_dims = []
        for dim, meta in self.dim_info.items():
            if "f_size" not in meta:
                continue
            if meta["f_size"] > 1:
                agg_dims.append(dim)
        return tuple(agg_dims)

    @property
    def pure_dims(self):
        """
        Display the 'pure' dimensions identified on creation. Pure dimensions
        are defined only by a size, with no array of values.
        """
        if not self.dim_info:
            return []

        pure_dims = []
        for dim, meta in self.dim_info.items():
            if meta["type"] == "pure":
                pure_dims.append(dim)
        return tuple(pure_dims)

    @property
    def coord_dims(self):
        """
        Display the coordinate dimensions identified on creation. Coordinate
        dimensions include an array of values for the dimension as a variable with
        the same name.
        """
        if not self.dim_info:
            return []

        coord_dims = []
        for dim, meta in self.dim_info.items():
            if meta["type"] == "coord":
                coord_dims.append(dim)
        return tuple(coord_dims)

    @property
    def scalar_vars(self):
        """
        Display the scalar variables identified on creation, which are
        single valued and are dimensionless.
        """
        if not self.var_info:
            return []

        scalar_vars = []
        for var, meta in self.var_info.items():
            if "dims" not in meta:
                scalar_vars.append(var)
            elif meta["dims"] == ():
                scalar_vars.append(var)

        return tuple(scalar_vars)

    @property
    def aggregated_vars(self):
        """
        Display the variables that vary across the aggregation dimensions.
        """
        if not self.var_info:
            return []

        agg_vars = []
        for var, meta in self.var_info.items():
            if "adims" in meta:
                agg_vars.append(var)
        return tuple(agg_vars)

    @property
    def identical_vars(self):
        """
        Display the variables that do not vary across the aggregation
        dimensions and must therefore be identical across all files.
        """
        if not self.var_info:
            return []

        id_vars = []
        for var, meta in self.var_info.items():
            if "adims" not in meta:
                id_vars.append(var)
            elif meta["adims"] == ():
                id_vars.append(var)
        return tuple(id_vars)

    def _apply_substitutions(self, substitutions: dict) -> None:
        """
        Apply CF-Compliant substitutions to the location data.

        Example:
        '/badc/cmip6':'https://esgf.ceda.ac.uk/badc/cmip6'
        """
        new_location = []
        for loc in self.location:
            for sub, base in substitutions.items():
                loc = loc.replace(sub, base)
                new_location.append(loc)
        self.location = np.array(new_location)

    def _apply_filters(self, updates, removals, global_attrs, var_info, dim_info):

        global_attrs, var_info, dim_info = self._apply_updates(
            updates, global_attrs, var_info, dim_info
        )
        global_attrs, var_info, dim_info = self._apply_removals(
            removals, global_attrs, var_info, dim_info
        )

        return global_attrs, var_info, dim_info

    def _apply_updates(self, updates, global_attrs, var_info, dim_info):
        global_u, vars_u, dims_u = {}, {}, {}
        for upd in updates.keys():
            if "." not in upd:
                global_u[upd] = updates[upd]
            else:
                item = upd.split(".")[0]
                if item in var_info.keys():
                    vars_u[upd] = updates[upd]
                elif item in dim_info.keys():
                    dims_u[upd] = updates[upd]
                else:
                    logger.warning(
                        "Attempting to set an attribute for a var/dim that"
                        f'is not present: "{item}"'
                    )

        for attr, upd in global_u.items():
            global_attrs[attr] = upd

        for attr, upd in vars_u.items():
            (v, vattr) = attr.split(".")
            var_info[v]["attrs"][vattr] = upd

        for attr, upd in dims_u.items():
            (d, dattr) = attr.split(".")
            dim_info[d]["attrs"][dattr] = upd

        return global_attrs, var_info, dim_info

    def _apply_removals(self, removals, global_attrs, var_info, dim_info):
        global_r, vars_r, dims_r = [], [], []
        for rem in removals:
            if "." not in rem:
                global_r.append(rem)
            else:
                item = rem.split(".")[0]
                if item in var_info.keys():
                    vars_r.append(rem)
                elif item in dim_info.keys():
                    dims_r.append(rem)
                else:
                    logger.warning(
                        "Attempting to remove an attribute for a var/dim that"
                        f'is not present: "{item}"'
                    )

        for rem in global_r:
            global_attrs.pop(rem)

        for rem in vars_r:
            (v, vattr) = rem.split(".")
            var_info[v]["attrs"].pop(rem)

        for rem in dims_r:
            (d, dattr) = rem.split(".")
            dim_info[v]["attrs"].pop(rem)

        return global_attrs, var_info, dim_info

    def _filter_files(self, files: list) -> list:
        """
        Filter the set of files to identify the trailing dimension
        indicative of multiple file locations. Also identifies the
        length of the longest filename to be used later when storing
        numpy string arrays.
        """

        filtered = []
        trailing_file = False

        max_files = 0
        for f in files:
            if isinstance(f, tuple):
                trailing_file = True
                if max_files < len(f):
                    max_files = len(f)

        if trailing_file:
            logger.error(
                "Deprecation Warning: Uris with multiple file options were "
                "deprecated in the official CF-1.13 release. This feature is "
                "allowed in the xarray reader CFAPyX only and will be removed "
                "as an option in the creation mode in future versions."
            )
            proceed = input("Do you wish to continue? (Y/N)")
            if proceed != "Y":
                raise KeyboardInterrupt

        for f in files:
            if trailing_file:
                fileopts = [""] * max_files
                if isinstance(f, tuple):
                    for x, c in enumerate(f):
                        fileopts[x] = c
                else:
                    fileopts[0] = f
                filtered.append(tuple(fileopts))
            else:
                filtered.append((f,))

        self.max_files = max_files

        return filtered

    def _call_file(self, file: str) -> netCDF4.Dataset:
        """
        Open the file as a netcdf dataset. If there are multiple filenames
        provided, use the first file. Also determine the longest filename
        to be used to define the ``uris`` parameter later.
        """

        if isinstance(file, tuple):
            ds = netCDF4.Dataset(file[0])
            for f in file:
                if len(f) > len(self.longest_filename):
                    self.longest_filename = f
        else:
            ds = netCDF4.Dataset(file)
            if len(file) > len(self.longest_filename):
                self.longest_filename = file

        return ds


def _display_attrs(attrs):
    for k, v in attrs.items():
        print(f" - {k}: {v}")
