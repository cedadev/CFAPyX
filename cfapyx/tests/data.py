"""Remote test data management using Pooch.

Fetches CFA test NetCDF/CFA-netCDF files on demand from the GitHub repository
and caches them locally with SHA-256 verification so large binary test files do
not need to be shipped in built source or wheel distributions.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

GITHUB_REPO = "cedadev/CFAPyX"
DEFAULT_GITHUB_REF = os.environ.get("CFAPYX_TEST_DATA_REF", "main")
BASE_URL = os.environ.get(
    "CFAPYX_TEST_DATA_URL",
    f"https://raw.githubusercontent.com/{GITHUB_REPO}/{DEFAULT_GITHUB_REF}/"
    "cfapyx/tests/test_space/",
)

RAIN_FRAGMENTS: tuple[str, ...] = tuple(f"rain/example{i}.nc" for i in range(10))

REGISTRY: dict[str, str] = {
    "rain/example0.nc": (
        "sha256:1bccd030e0eb92e819e295ddf8c16f7fb4d5c088126e75a4168c2589544e3f3b"
    ),
    "rain/example1.nc": (
        "sha256:d5059045867e714305402838a90470a507041e053f89dfb30c09e99af879fbc8"
    ),
    "rain/example2.nc": (
        "sha256:9ecdc26995f61e75785c7d004adbd642d0c60b8dab0fd15b129efacab4276b45"
    ),
    "rain/example3.nc": (
        "sha256:c62ed2501ffc5d030e5c4f937d09c90e97fcf59b4726528157d902dd1884da3c"
    ),
    "rain/example4.nc": (
        "sha256:9de323fdf73d955c3f013a440f73a92fb251f8b13a12a4d108b74bb4ad514fc7"
    ),
    "rain/example5.nc": (
        "sha256:0fde14dbb89b74882a814ee72573da1987a82fc31caa74bd860fca18809c2a58"
    ),
    "rain/example6.nc": (
        "sha256:7af85fda49915473904a40814da45fa63acfc3fdc5ed788805327a9f0ff4c4a8"
    ),
    "rain/example7.nc": (
        "sha256:32de568502b8be6158e6cee4fdeb2efebc224a100812a2de2c9e9507ca824d94"
    ),
    "rain/example8.nc": (
        "sha256:8f25d6f71b96914c0d80fab8b92bf8ffe01e71d73b020a5473bd2e58b093df23"
    ),
    "rain/example9.nc": (
        "sha256:e2be583408d8f1e7ef53216118a4857339d7a540f89f98558228d5efde80ed45"
    ),
    "rain/rainmaker.nca": (
        "sha256:80fe3e7f5a5d9a7ced9d84b6594b1ebe5e36fe602b874b99e5f4b0198500ea4d"
    ),
    "testrain.nca": (
        "sha256:587cffd2d9b0543636665444e248c8ff641349b511dfb2611b90e6bc706fa9f1"
    ),
    "testrain_1.12.nca": (
        "sha256:2d3837a4654062a684475627f17f11cc04199665011d0d9646bf064d3a4dcc56"
    ),
    "test_outputs/testrain.nca": (
        "sha256:c8935b402cd451bb27e0b0eab07d64778e985b6ad26c015ee9e90e77c9b47ed0"
    ),
}

# Prefix recorded inside remote `testrain.nca` `fragment_uris_0`
LEGACY_FRAGMENT_PREFIX = "cfapyx/tests/test_space"


def resolve_cache_dir(cache_dir: str | os.PathLike[str] | None = None) -> Path:
    """Resolve a writable cache directory for Pooch downloads.

    Falls back to the system temporary directory in containerised build
    environments (such as ``conda-build``) where ``$HOME`` may not be writable.
    """
    if cache_dir is not None:
        return Path(cache_dir)

    env_dir = os.environ.get("CFAPYX_TEST_DATA_DIR")
    if env_dir:
        return Path(env_dir)

    try:
        import pooch

        default_path = Path(pooch.os_cache("cfapyx"))
    except ImportError:
        default_path = Path.home() / ".cache" / "cfapyx"

    try:
        default_path.mkdir(parents=True, exist_ok=True)
        return default_path
    except OSError:
        fallback = Path(tempfile.gettempdir()) / "cfapyx_test_data"
        fallback.mkdir(parents=True, exist_ok=True)
        return fallback


def get_test_pooch(cache_dir: str | os.PathLike[str] | None = None):
    """Create a configured ``pooch.Pooch`` manager for CFAPyX test datasets."""
    try:
        import pooch
    except ImportError as err:
        raise ImportError(
            "Running CFAPyX remote data tests requires 'pooch'. "
            "Install it with `pip install pooch` or `poetry install --with test`."
        ) from err

    target_dir = resolve_cache_dir(cache_dir)
    base_url = BASE_URL if BASE_URL.endswith("/") else f"{BASE_URL}/"
    return pooch.create(
        path=target_dir,
        base_url=base_url,
        env="CFAPYX_TEST_DATA_DIR",
        registry=REGISTRY,
    )


def fetch_rain_fragments(
    cache_dir: str | os.PathLike[str] | None = None,
) -> tuple[str, list[str]]:
    """Fetch ``rain/example*.nc`` fragments and return ``(cache_dir, files)``."""
    fetcher = get_test_pooch(cache_dir=cache_dir)
    files = [fetcher.fetch(rel_path) for rel_path in RAIN_FRAGMENTS]
    return str(fetcher.abspath), files


def fetch_testrain_dataset(
    cache_dir: str | os.PathLike[str] | None = None,
) -> tuple[str, str]:
    """Fetch ``testrain.nca`` and its referenced ``rain/example*.nc`` fragments.

    Returns ``(nca_filepath, cache_dir)`` where ``cache_dir`` can be substituted
    for :data:`LEGACY_FRAGMENT_PREFIX` via ``cfa_options={'substitutions': ...}``.
    """
    fetcher = get_test_pooch(cache_dir=cache_dir)
    for rel_path in RAIN_FRAGMENTS:
        fetcher.fetch(rel_path)
    nca_path = fetcher.fetch("testrain.nca")
    return nca_path, str(fetcher.abspath)
