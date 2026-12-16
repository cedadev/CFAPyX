import logging
import os

from cfapyx.tests.data import BASE_URL, RAIN_FRAGMENTS, REGISTRY, resolve_cache_dir

logger = logging.getLogger(__name__)


class TestPath:
    def testpath(self, pooch_cache_dir=None):
        cache_dir = pooch_cache_dir or str(resolve_cache_dir())
        logger.error(os.getcwd())
        logger.error(cache_dir)
        assert BASE_URL.startswith("https://")
        assert "testrain.nca" in REGISTRY
        for rel_path in RAIN_FRAGMENTS:
            assert rel_path in REGISTRY
            assert REGISTRY[rel_path].startswith("sha256:")
