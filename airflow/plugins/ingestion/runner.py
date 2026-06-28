"""
IngestionRunner — config-driven REST API ingestion to MinIO/Iceberg (Bronze).

Handles:
- API key and Bearer token auth
- Page-param and Link-header pagination
- Incremental cursor (datetime / date)
- Exponential backoff retry
- Rate limit handling (429 → wait and retry)
- Parquet write to MinIO via PyArrow
- Metadata columns (_loaded_at, _source, _batch_id, _raw)
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Generator
from urllib.parse import urljoin

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from botocore.client import Config
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)


class IngestionRunner:
    def __init__(self, source_config: dict, endpoint_config: dict):
        self.source = source_config
        self.ep = endpoint_config
        self.session = self._build_session()
        self.s3 = self._build_s3_client()

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=5,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)

        auth = self.source.get("auth", {})
        if auth.get("type") == "bearer_token":
            token = os.environ.get(auth["env_var"], "")
            session.headers["Authorization"] = f"Bearer {token}"
        elif auth.get("type") == "api_key":
            key = os.environ.get(auth["env_var"], "")
            session.headers[auth.get("header_name", "X-API-Key")] = key

        return session

    def _build_s3_client(self):
        return boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )

    def _paginate(self, url: str, params: dict) -> Generator[list, None, None]:
        pagination = self.ep.get("pagination", {})
        ptype = pagination.get("type", "none")
        max_pages = pagination.get("max_pages", 100)
        page = pagination.get("start_page", 1)

        while page <= max_pages:
            if ptype == "page_param":
                params[pagination["param"]] = page

            log.debug("GET %s params=%s", url, params)
            resp = self.session.get(url, params=params, timeout=30)

            if resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 60))
                log.warning("Rate limited — sleeping %ds", wait)
                time.sleep(wait)
                continue

            resp.raise_for_status()
            data = resp.json()

            if isinstance(data, dict):
                records = (
                    data.get("data")
                    or data.get("results")
                    or data.get("items")
                    or [data]
                )
            else:
                records = data

            if not records:
                break

            yield records

            if ptype == "link_header":
                link = resp.headers.get("Link", "")
                if 'rel="next"' not in link:
                    break
                for part in link.split(","):
                    if 'rel="next"' in part:
                        url = part.split(";")[0].strip().strip("<>")
                        params = {}
                        break
            elif ptype == "none":
                break
            else:
                page += 1

    def _get_cursor(self) -> str | None:
        key = f"_cursors/{self.source['source']}/{self.ep['name']}.json"
        try:
            obj = self.s3.get_object(Bucket="bronze", Key=key)
            return json.loads(obj["Body"].read()).get("cursor")
        except Exception:
            return None

    def _save_cursor(self, value: str) -> None:
        key = f"_cursors/{self.source['source']}/{self.ep['name']}.json"
        self.s3.put_object(
            Bucket="bronze",
            Key=key,
            Body=json.dumps({"cursor": value, "updated_at": datetime.utcnow().isoformat()}),
        )

    def _write_parquet(self, records: list[dict], batch_id: str) -> str:
        loaded_at = datetime.now(timezone.utc).isoformat()
        enriched = [
            {
                **r,
                "_loaded_at": loaded_at,
                "_source": self.source["source"],
                "_endpoint": self.ep["name"],
                "_batch_id": batch_id,
                "_raw": json.dumps(r),
            }
            for r in records
        ]

        table = pa.Table.from_pylist(enriched)
        dest = self.ep.get("destination", {})
        date_str = datetime.utcnow().strftime("%Y/%m/%d")
        key = (
            f"{dest.get('bronze_table', self.ep['name'])}/"
            f"dt={date_str}/{batch_id}.parquet"
        )

        import io
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)

        self.s3.put_object(Bucket="bronze", Key=key, Body=buf.read())
        log.info("Written s3://bronze/%s (%d rows)", key, len(enriched))
        return key

    def run(self, logical_date: datetime | None = None) -> dict:
        batch_id = str(uuid.uuid4())
        base_url = self.source["base_url"].rstrip("/")
        path = self.ep["path"]

        path_params_list = self.ep.get("path_params", [None])
        params = dict(self.ep.get("params", {}))

        inc = self.ep.get("incremental", {})
        cursor = None
        if inc.get("enabled"):
            cursor = self._get_cursor()
            if cursor and inc.get("cursor_type") == "datetime":
                params["since"] = cursor

        all_records: list[dict] = []
        max_cursor_value: str | None = cursor

        for path_param in path_params_list:
            if path_param:
                resolved_path = path.format(**path_param)
            else:
                resolved_path = path

            url = urljoin(base_url + "/", resolved_path.lstrip("/"))

            for page_records in self._paginate(url, dict(params)):
                if path_param:
                    page_records = [dict(r, **{f"_pp_{k}": v for k, v in path_param.items()}) for r in page_records]

                if inc.get("enabled") and cursor and inc.get("cursor_field"):
                    cf = inc["cursor_field"]
                    page_records = [
                        r for r in page_records
                        if self._get_nested(r, cf, "") > cursor
                    ]

                all_records.extend(page_records)

                if inc.get("enabled") and inc.get("cursor_field"):
                    cf = inc["cursor_field"]
                    for r in page_records:
                        val = self._get_nested(r, cf, "")
                        if val and (not max_cursor_value or val > max_cursor_value):
                            max_cursor_value = val

        if not all_records:
            log.info("No new records for %s/%s", self.source["source"], self.ep["name"])
            return {"rows_written": 0, "batch_id": batch_id}

        s3_key = self._write_parquet(all_records, batch_id)

        if inc.get("enabled") and max_cursor_value and max_cursor_value != cursor:
            self._save_cursor(max_cursor_value)

        return {
            "rows_written": len(all_records),
            "batch_id": batch_id,
            "s3_key": s3_key,
        }

    @staticmethod
    def _get_nested(obj: dict, dotted_key: str, default: Any = None) -> Any:
        keys = dotted_key.split(".")
        for k in keys:
            if isinstance(obj, dict):
                obj = obj.get(k, default)
            else:
                return default
        return obj