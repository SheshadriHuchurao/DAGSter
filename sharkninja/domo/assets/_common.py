"""Common functionality for interacting with domo."""

import gzip
import os
from datetime import datetime
from typing import Any, List

import requests
from dagster_aws import s3
from requests.auth import HTTPBasicAuth

from sharkninja.common import env_id
from sharkninja.domo import _constants


def get_data_domo(s3_resource: s3.S3Resource, dataset_id: str) -> None:
    """Domo API docs are here https://developer.domo.com/portal/
    e0a20a74a7754-data-connection-via-api-overview

    :param str dataset_id: dataset_id from domo
    """

    domo_access_token: str = get_access_token()
    data_url: str = (
        f"https://api.domo.com/v1/datasets/{dataset_id}/data?includeHeader=true"
    )
    headers: dict[str, str] = {
        "Accept": "text/csv",
        "Authorization": "Bearer " + domo_access_token,
    }

    # Get response as stream

    response: requests.Response = requests.get(
        url=data_url, headers=headers, stream=True, timeout=3600
    )
    response.raise_for_status()

    response.encoding = "utf-8"

    current_chunk: List[str] = []
    chunk_count: int = 0
    header: str = ""
    all_chunks: List[str] = []

    def write_chunk(
        chunk_num: int, lines: List[str], header_line: str
    ) -> None:
        """Helper function to write and upload a chunk of data"""
        # Use dataset_id in filename to prevent collisions
        chunk_filename: str = f"domo_{dataset_id}_chunk{chunk_num}.csv.gz"
        with gzip.open(chunk_filename, "wt") as f_out:
            f_out.write(header_line)
            f_out.writelines(lines)
        all_chunks.append(chunk_filename)

    # Process the streaming response line by line
    for line in response.iter_lines(decode_unicode=True):
        if header == "":
            header = str(line) + "\n"
            continue

        # Skip empty lines
        if not line.strip():
            continue

        current_chunk.append(str(line) + "\n")

        if len(current_chunk) >= _constants.CHUNK_SIZE:
            chunk_count += 1
            write_chunk(chunk_count, current_chunk, header)
            current_chunk = []

    # Write any remaining lines
    if current_chunk:
        chunk_count += 1
        write_chunk(chunk_count, current_chunk, header)

    msg: str = (
        f"[{datetime.now()}] Dataset {dataset_id}: "
        f"downloaded successfully in {chunk_count} chunks."
    )
    print(msg)

    for chunk_filename in all_chunks:
        aws_upload(s3_resource, dataset_id, chunk_filename, chunk_filename)
        os.remove(chunk_filename)


def aws_upload(
    s3_resource: s3.S3Resource,
    dataset_id: str,
    local_filename: str,
    remote_filename: str,
) -> None:
    """Uploads a local file into AWS S3"""

    s3_path: Any = get_s3_path(dataset_id)

    s3_client = s3_resource.get_client()
    s3_client.upload_file(
        local_filename, _constants.BUCKET, f"{str(s3_path)}/{remote_filename}"
    )


def get_s3_path(dataset_id: str) -> str:
    """Returns the dataset-specific s3 path for the domo data"""
    return str(env_id.path / "data" / "2domo" / dataset_id)


def get_access_token() -> str:
    """Retrieves access token from domo"""
    # Replace these with your actual Client ID and Client Secret
    client_id: str = os.getenv("DOMO_API_CLIENT_ID", "")
    client_secret: str = os.getenv("DOMO_API_CLIENT_SECRET", "")

    # Endpoint to request the token
    url: str = "https://api.domo.com/oauth/token"

    # Prepare the request data
    data: dict[str, str] = {
        "grant_type": "client_credentials",
        "scope": "data",  # Modify scope if needed
    }

    # Make the POST request to get the token
    response: requests.Response = requests.post(
        url,
        auth=HTTPBasicAuth(client_id, client_secret),
        data=data,
        timeout=60,
    )

    response.raise_for_status()
    access_token: str = response.json().get("access_token")
    print("Access Token: Downloaded")

    return access_token
