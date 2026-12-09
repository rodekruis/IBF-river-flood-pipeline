import json
import os
import sys
import tempfile
from datetime import datetime, timedelta
from itertools import chain, islice
from uuid import uuid4

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import click
import azure.cosmos.cosmos_client as cosmos_client
from azure.storage.blob import BlobServiceClient

from floodpipeline.load import get_cosmos_query
from floodpipeline.secrets import Secrets
from floodpipeline.settings import Settings

# data types that accumulate over time and are subject to the 20 GB Cosmos DB
# logical partition limit (partition key = country); thresholds are excluded
# because they are managed with replace_country=True and do not accumulate
DATA_TYPES = ["discharge", "discharge-station", "forecast", "forecast-station"]
EARLIEST_DATE = datetime(2020, 1, 1)  # no pipeline data exists before this date
ARCHIVE_BLOCK_SIZE = 4 * 1024 * 1024

secrets = Secrets()
settings = Settings("config/config.yaml")


def month_ranges(start: datetime, end: datetime):
    """Yield (month_start, month_end) pairs covering [start, end], second precision"""
    month_start = start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    while month_start <= end:
        if month_start.month == 12:
            next_month = month_start.replace(year=month_start.year + 1, month=1)
        else:
            next_month = month_start.replace(month=month_start.month + 1)
        month_end = min(next_month - timedelta(seconds=1), end)
        yield month_start, month_end
        month_start = next_month


def archive_and_delete(container, records, data_type: str, country: str, month: str):
    """Stream a month to disk and blob storage, then delete archived versions."""
    records = iter(records)
    first = next(records, None)
    if first is None:
        return 0

    archive_id = uuid4().hex
    filename = f"{data_type}_{country}_{month}.json"
    local_path = os.path.join("data", "updates", f"{archive_id}_{filename}")
    blob_path = (
        f"{settings.get_setting('blob_storage_path')}/cosmos-archive"
        f"/{data_type}/{country}/{archive_id}/{filename}"
    )
    with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as manifest:
        count = 0
        with open(local_path, "x", encoding="utf-8") as file:
            file.write("[")
            for record in chain((first,), records):
                etag = record.get("_etag")
                if not isinstance(etag, str) or not etag or etag == "*":
                    raise ValueError(f"Record {record['id']} has no valid ETag")
                if count:
                    file.write(",")
                json.dump(record, file)
                manifest.write(json.dumps([record["id"], etag]) + "\n")
                count += 1
            file.write("]")
        blob_service = BlobServiceClient.from_connection_string(
            f"DefaultEndpointsProtocol=https;"
            f'AccountName={secrets.get_secret("BLOB_ACCOUNT_NAME")};'
            f'AccountKey={secrets.get_secret("BLOB_ACCOUNT_KEY")};'
            f"EndpointSuffix=core.windows.net",
            max_single_put_size=ARCHIVE_BLOCK_SIZE,
            max_block_size=ARCHIVE_BLOCK_SIZE,
        )
        blob = blob_service.get_blob_client(
            container=settings.get_setting("blob_container"), blob=blob_path
        )
        with open(local_path, "rb") as file:
            blob.upload_blob(file, overwrite=False)
        os.remove(local_path)
        print(f"archived {count} records to blob {blob_path}")

        manifest.seek(0)
        deleted = 0
        while True:
            entries = list(islice(manifest, 100))
            if not entries:
                break
            batch = []
            for entry in entries:
                record_id, etag = json.loads(entry)
                batch.append(("delete", (record_id,), {"if_match_etag": etag}))
            container.execute_item_batch(batch_operations=batch, partition_key=country)
            deleted += len(batch)
            if deleted % 1000 == 0 or deleted == count:
                print(f"deleted {deleted}/{count} records")
    return count


@click.command()
@click.option("--country", "-c", help="country ISO3", default="all")
@click.option(
    "--days",
    "-d",
    help="retention period in days",
    type=click.IntRange(min=1),
    default=365,
)
@click.option(
    "--dry-run",
    help="only count old records, do not archive or delete",
    default=False,
    is_flag=True,
)
def cleanup_pipeline_data(country, days, dry_run):
    os.makedirs(os.path.join("data", "updates"), exist_ok=True)

    if country != "all" and country not in [
        c["name"] for c in settings.get_setting("countries")
    ]:
        raise ValueError(f"No config found for country {country}")
    countries = (
        [c["name"] for c in settings.get_setting("countries")]
        if country == "all"
        else [country]
    )
    end_date = datetime.now() - timedelta(days=days)

    cosmos_db = cosmos_client.CosmosClient(
        secrets.get_secret("COSMOS_URL"),
        {"masterKey": secrets.get_secret("COSMOS_KEY")},
        user_agent="sml-api",
        user_agent_overwrite=True,
    ).get_database_client("flood-pipeline")

    for country in countries:
        for data_type in DATA_TYPES:
            container = cosmos_db.get_container_client(data_type)
            total = 0
            for month_start, month_end in month_ranges(EARLIEST_DATE, end_date):
                query = get_cosmos_query(month_start, month_end, country)
                records = container.query_items(
                    query=query, partition_key=country, max_item_count=1000
                )
                if dry_run:
                    total += sum(1 for _ in records)
                else:
                    total += archive_and_delete(
                        container,
                        records,
                        data_type,
                        country,
                        month_start.strftime("%Y-%m"),
                    )
            verb = "would delete" if dry_run else "deleted"
            print(
                f"{country} {data_type}: {verb} {total} records "
                f"older than {end_date.strftime('%Y-%m-%d')}"
            )


if __name__ == "__main__":
    cleanup_pipeline_data()
