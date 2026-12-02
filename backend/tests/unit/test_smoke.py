import etl_studio


def test_package_version() -> None:
    assert etl_studio.__version__ == "0.1.0"
