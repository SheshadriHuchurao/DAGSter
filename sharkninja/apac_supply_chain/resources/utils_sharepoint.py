"""SharePoint retry and traversal helpers used by APAC utils."""

import io
import time
from functools import wraps
from typing import Any, Callable, Tuple

import requests


def retry_on_transient_errors(
    max_retries: int = 5,
    base_delay: int = 2,
    allowed_statuses: Tuple[int, ...] = (429, 500, 502, 503, 504),
) -> Callable:
    """Retry decorator for transient HTTP and network errors with backoff."""

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any):
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except requests.exceptions.HTTPError as exc:
                    status = exc.response.status_code if exc.response else None
                    if status in allowed_statuses:
                        print(
                            f"Transient HTTP error {status}: {exc}. Retrying..."
                        )
                    else:
                        raise
                except requests.exceptions.RequestException as exc:
                    print(f"Network error: {exc}. Retrying...")

                delay = base_delay * (2**attempt)
                print(f"Retrying in {delay} seconds...")
                time.sleep(delay)

            raise RuntimeError(f"Failed after {max_retries} retries.")

        return wrapper

    return decorator


@retry_on_transient_errors(max_retries=5, base_delay=3)
def download_sharepoint_file(file_obj: Any):
    """Download file bytes from SharePoint with retries."""

    file_stream = io.BytesIO()
    file_obj.download(file_stream).execute_query()
    file_stream.seek(0)
    return file_stream


@retry_on_transient_errors(max_retries=5, base_delay=3)
def get_sharepoint_files(category: Any):
    """Fetch files from a SharePoint category folder with retries."""

    return category.get_files().execute_query()


@retry_on_transient_errors(max_retries=5, base_delay=3)
def get_sharepoint_folders(folder: Any):
    """Fetch subfolders from a SharePoint folder with retries."""

    return folder.get_folders().execute_query()


def get_sharepoint_files_recursive(root_folder: Any) -> list[Any]:
    """Recursively collect files under a SharePoint folder."""

    all_files: list[Any] = []
    queue: list[Any] = [root_folder]

    while queue:
        current = queue.pop(0)
        try:
            files = get_sharepoint_files(current)
            if files:
                all_files.extend(files)
        except RuntimeError:
            pass

        try:
            subfolders = get_sharepoint_folders(current)
            if subfolders:
                queue.extend(subfolders)
        except RuntimeError:
            pass

    return all_files
