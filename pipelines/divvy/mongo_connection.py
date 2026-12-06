from dotenv import dotenv_values
from pymongo import MongoClient

from collect_once import PROJECT_ROOT


def connect_mongo():
    config = dotenv_values(
        PROJECT_ROOT / ".env.pipeline",
        interpolate=False,
    )

    required = (
        "MONGODB_HOST",
        "MONGODB_USERNAME",
        "MONGODB_PASSWORD",
        "MONGODB_DATABASE",
    )
    missing = [key for key in required if not config.get(key)]
    if missing:
        raise ValueError(f"Missing configuration keys: {missing}")

    client = MongoClient(
        f"mongodb+srv://{config['MONGODB_HOST']}/",
        username=config["MONGODB_USERNAME"],
        password=config["MONGODB_PASSWORD"],
        authSource="admin",
        serverSelectionTimeoutMS=15000,
        connectTimeoutMS=15000,
        appname="DivvyOperationsLens",
    )
    return client, client[config["MONGODB_DATABASE"]]


def main():
    client, database = connect_mongo()
    try:
        client.admin.command("ping")
        collections = database.list_collection_names()
        print("PASS: Connected to MongoDB Atlas")
        print("PASS: Can list collections in the configured database")
        print(f"Collection count: {len(collections)}")
    finally:
        client.close()


if __name__ == "__main__":
    main()