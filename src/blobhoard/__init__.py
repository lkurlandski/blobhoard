"""blobhoard: a sharded, content-addressed store for large binary objects."""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version

try:
    __version__: str = version("blobhoard")
except PackageNotFoundError:  # pragma: no cover - running from an uninstalled tree
    __version__ = "0.0.0+unknown"

__all__ = ["__version__"]
