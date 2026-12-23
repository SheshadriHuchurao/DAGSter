"""Utility script to fetch Admitad campaign IDs.

Usage:
    source .venv/bin/activate
    python -m sharkninja.admitad_api.fetch_campaign_id
"""

import os
import sys
from base64 import b64encode

import requests
from dotenv import load_dotenv

from sharkninja.admitad_api import _constants


def main() -> None:
    """Fetches and prints all campaign IDs for the authenticated advertiser."""
    load_dotenv()

    client_id = os.getenv("ADMITAD_CLIENT_ID")
    client_secret = os.getenv("ADMITAD_CLIENT_SECRET")

    if not client_id or not client_secret:
        print(
            "Error: ADMITAD_CLIENT_ID and ADMITAD_CLIENT_SECRET must be set "
            "in your .env file."
        )
        sys.exit(1)

    print("Obtaining access token...")
    auth_header = b64encode(f"{client_id}:{client_secret}".encode()).decode()
    token_response = requests.post(
        f"{_constants.API_BASE_URL}/token/",
        headers={
            "Authorization": f"Basic {auth_header}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "scope": "advertiser_info",
        },
        timeout=30,
    )
    token_response.raise_for_status()
    token = token_response.json()["access_token"]
    print("Access token obtained.\n")

    headers = {"Authorization": f"Bearer {token}"}
    response = requests.get(
        f"{_constants.API_BASE_URL}/advertiser/info/",
        headers=headers,
        timeout=30,
    )
    response.raise_for_status()
    programs = response.json()

    if isinstance(programs, list):
        print(f"Found {len(programs)} program(s):\n")
        for program in programs:
            print(f"  Campaign ID:   {program.get('campaign_id')}")
            print(f"  Campaign Name: {program.get('campaign_name')}")
            print(f"  Campaign Code: {program.get('campaign_code')}")
            print()
    elif isinstance(programs, dict) and "campaign_id" in programs:
        print("Found 1 program:\n")
        print(f"  Campaign ID:   {programs.get('campaign_id')}")
        print(f"  Campaign Name: {programs.get('campaign_name')}")
        print(f"  Campaign Code: {programs.get('campaign_code')}")
    else:
        print("Response:")
        print(programs)

    print("Set ADMITAD_CAMPAIGN_ID in your .env file to the desired ID above.")


if __name__ == "__main__":
    main()
