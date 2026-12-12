import os
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog


def open_catalog() -> SqlCatalog:
    database = Path(os.environ["ICEBERG_CATALOG_PATH"]).resolve(strict=True)
    return SqlCatalog(
        os.environ["ICEBERG_CATALOG_NAME"],
        uri=f"sqlite:///{database}",
        warehouse=os.environ["ICEBERG_WAREHOUSE"],
        init_catalog_tables="false",
        **{
            "s3.endpoint": os.environ["RUSTFS_ENDPOINT"],
            "s3.region": os.environ["RUSTFS_REGION"],
            "s3.access-key-id": os.environ["RUSTFS_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["RUSTFS_SECRET_KEY"],
            "s3.force-virtual-addressing": "false",
        },
    )
