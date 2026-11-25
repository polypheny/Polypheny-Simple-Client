"""Create the document collections used by the CH2 loader in a fresh namespace."""
import json
import os
import re
import sys

from bson import ObjectId
from pymongo import MongoClient
from contextlib import contextmanager

import constants
from drivers.polyphenydriver import PolyphenyDriver
from util.scaleparameters import makeWithScaleFactor


@contextmanager
def setup_connection(config):
    driver = PolyphenyDriver(None, 0)
    driver.loadConfig(config)
    try:
        yield driver
        driver.connection.commit()
    except Exception:
        driver.connection.rollback()
        raise
    finally:
        driver.connection.close()


def validate_load(warehouses, scale_factor, empty=False):
    scale = makeWithScaleFactor(warehouses, 1, scale_factor)
    districts = warehouses * scale.districtsPerWarehouse
    expected = {
        "item": scale.items,
        "warehouse": warehouses,
        "district": districts,
        "customer": districts * scale.customersPerDistrict,
        "orders": districts * scale.customersPerDistrict,
        "neworder": districts * scale.newOrdersPerDistrict,
        "history": districts * scale.customersPerDistrict,
        "stock": warehouses * scale.items,
        "supplier": constants.NUM_SUPPLIERS,
        "nation": constants.NUM_NATIONS,
        "region": constants.NUM_REGIONS,
        # CH2 embeds order lines in orders rather than loading this collection.
        constants.TABLENAME_ORDERLINE: 0,
    }
    config = {key: default for key, (_, default) in PolyphenyDriver.DEFAULT_CONFIG.items()}
    counts = {}
    with setup_connection(config) as driver:
        for table, count in expected.items():
            collection = constants.COLLECTIONS_DICT[table]
            driver.executeMql(f'db.{collection}.aggregate([{{"$count":"count"}}])')
            row = next(iter(driver.cursor), {})
            actual = int(row.get("count", 0))
            wanted = 0 if empty else count
            if actual != wanted:
                raise RuntimeError(f"Incomplete CH2 load: {collection}: expected {wanted}, got {actual}")
            counts[collection] = actual
    return counts


# Polypheny's MQL createIndex is not implemented. Create native indexes only
# during setup; workload reads and writes continue to go through Polypheny.
INDEXES = {
    "item": [("i_id",)],
    "warehouse": [("w_id",)],
    "district": [("d_w_id", "d_id")],
    "customer": [("c_w_id", "c_d_id", "c_id"), ("c_w_id", "c_d_id", "c_last")],
    "stock": [("s_w_id", "s_i_id")],
    "neworder": [("no_w_id", "no_d_id", "no_o_id")],
    "orders": [("o_w_id", "o_d_id", "o_id"), ("o_w_id", "o_d_id", "o_c_id")],
}


def create_indexes(driver):
    with MongoClient(os.environ.get("CH2_MONGO_HOST", "mongo"),
                     int(os.environ.get("CH2_MONGO_PORT", "27017")),
                     serverSelectionTimeoutMS=10000) as mongo:
        for table, indexes in INDEXES.items():
            collection = constants.COLLECTIONS_DICT[table]
            marker = ObjectId()
            driver.insertOne(collection, {"_id": str(marker)})
            driver.connection.commit()
            try:
                # Discover the placement using the indexed marker, rather than
                # assuming Polypheny's physical database/collection names.
                matches = []
                for database in mongo.list_database_names():
                    if database in ("admin", "config", "local"):
                        continue
                    for name in mongo[database].list_collection_names():
                        physical = mongo[database][name]
                        if not name.startswith("system.") and physical.find_one({"_id": {"$in": [marker, str(marker)]}}, {"_id": 1}):
                            matches.append(physical)
                if len(matches) != 1:
                    raise RuntimeError(f"Expected one MongoDB placement for {collection}, found {len(matches)}")
                for fields in indexes:
                    matches[0].create_index([(field, 1) for field in fields], name="ch2_" + "_".join(fields))
                print(f"CH2 setup: indexes created for {collection}", flush=True)
            finally:
                driver.deleteOne(collection, {"_id": str(marker)})
                driver.connection.commit()


def main():
    config = {key: default for key, (_, default) in PolyphenyDriver.DEFAULT_CONFIG.items()}
    namespace = config["namespace"]
    if not re.fullmatch(r"[a-z][a-z0-9_]*", namespace):
        raise ValueError(f"Invalid document namespace: {namespace}")
    store = os.environ.get("CH2_STORE")
    placement = f".store({json.dumps(store)})" if store else ""
    with setup_connection(config) as driver:
        if sys.argv[1:] == ["--ready"]:
            driver.cursor.executeany("sql", "SELECT 1", namespace="public")
            return
        if os.environ.get("CH2_CREATE_STORE", "false").lower() == "true":
            if not store or not re.fullmatch(r"[a-z][a-z0-9_]*", store):
                raise ValueError(f"Invalid adapter name: {store}")
            settings = json.dumps({
                "mode": "remote",
                "host": os.environ.get("CH2_MONGO_HOST", "mongo"),
                "port": os.environ.get("CH2_MONGO_PORT", "27017"),
                "trxLifetimeLimit": "1209600",
            }).replace("'", "''")
            driver.cursor.executeany(
                "sql",
                f"ALTER ADAPTERS ADD \"{store}\" USING 'MongoDB' AS STORE WITH '{settings}'",
                namespace="public",
            )
            driver.connection.commit()
        driver.cursor.executeany("sql", f'CREATE DOCUMENT NAMESPACE "{namespace}"', namespace="public")
        for table in constants.CH2_TABLE_COLUMNS:
            collection = constants.COLLECTIONS_DICT[table]
            driver.executeMql(f"db.createCollection({json.dumps(collection)}){placement}")
        driver.connection.commit()
        if os.environ.get("CH2_CREATE_INDEXES", "true").lower() == "true":
            create_indexes(driver)


if __name__ == "__main__":
    main()
