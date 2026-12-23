from pathlib import Path
from typing import Final

GROUP_NAME: Final = "listrak"

LOCAL_ROOT_FOLDER: Final = Path("listrak_stage")
ALREADY_COPIED_FILES_LIST: Final = Path("already_copied_files.json")
S3_COPIED_FILES_KEY: Final = Path(
    f"{LOCAL_ROOT_FOLDER}/{ALREADY_COPIED_FILES_LIST}"
)

SFTP_REMOTE_DIR: Final = Path(".")
DOWNLOAD_DIR: Final = Path("./tmp_listrak_email_sms")
