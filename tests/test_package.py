import blobhoard


def test_version_is_set() -> None:
    assert isinstance(blobhoard.__version__, str)
    assert blobhoard.__version__
