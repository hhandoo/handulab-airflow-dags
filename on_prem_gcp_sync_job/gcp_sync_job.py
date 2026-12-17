
import os
import json
import hashlib
import logging

from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from google.cloud import storage
from google.oauth2 import service_account


# ============================================================
# CONFIGURATION PATHS
# ============================================================

SOURCE_ROOT = Path("/DATA/Media/programs_and_routines")

CONFIG_DIR = SOURCE_ROOT / "service_acct_creds"
CONFIG_FILE = CONFIG_DIR / "gcp_config.json"

# Never synchronize this directory.
EXCLUDED_DIRECTORIES = {
    "service_acct_creds",
}

# Explicit folder allowlist.
ALLOWED_FOLDERS = [
    "eci_affidavit",
    "imf_data",
    "openfda",
    "who_gho",
    "worldbank_data360",
    "yt_crop_download",
]

logger = logging.getLogger(__name__)


# ============================================================
# LOAD GCP CONFIGURATION
# ============================================================

def load_gcp_configuration():

    if not CONFIG_FILE.is_file():
        raise FileNotFoundError(
            f"GCP configuration not found: {CONFIG_FILE}"
        )

    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        config = json.load(file)

    required_fields = {
        "project_id",
        "bucket_name",
        "credentials_file",
    }

    missing = required_fields - config.keys()

    if missing:
        raise ValueError(
            f"Missing GCP configuration fields: {missing}"
        )

    project_id = config["project_id"]
    bucket_name = config["bucket_name"]
    credentials_filename = config["credentials_file"]

    if not all(
        isinstance(value, str) and value.strip()
        for value in [project_id, bucket_name, credentials_filename]
    ):
        raise ValueError("GCP configuration contains empty values.")

    # Prevent directory traversal.
    if Path(credentials_filename).name != credentials_filename:
        raise ValueError("Invalid credentials filename.")

    if credentials_filename == CONFIG_FILE.name:
        raise ValueError("Configuration cannot be used as credentials.")

    credentials_file = CONFIG_DIR / credentials_filename

    if not credentials_file.is_file():
        raise FileNotFoundError(
            f"Credentials file not found: {credentials_file}"
        )

    if credentials_file.is_symlink():
        raise ValueError("Credentials file cannot be a symbolic link.")

    credentials = service_account.Credentials.from_service_account_file(
        str(credentials_file)
    )

    client = storage.Client(
        project=project_id,
        credentials=credentials,
    )

    bucket = client.bucket(bucket_name)

    # Verify bucket access before making changes.
    bucket.reload()

    logger.info("GCP project: %s", project_id)
    logger.info("GCS bucket: %s", bucket_name)

    return client, bucket


# ============================================================
# VALIDATE SELECTED FOLDERS
# ============================================================

def validate_and_build_manifest(selected_folders):

    if not isinstance(selected_folders, list) or not selected_folders:
        raise ValueError("Select at least one folder.")

    if len(selected_folders) != len(set(selected_folders)):
        raise ValueError("Duplicate folder selections are not allowed.")

    invalid = set(selected_folders) - set(ALLOWED_FOLDERS)

    if invalid:
        raise ValueError(f"Invalid folder selection: {invalid}")

    root = SOURCE_ROOT.resolve(strict=True)

    if not root.is_dir():
        raise NotADirectoryError(root)

    manifest = {}

    for folder in selected_folders:

        if folder in EXCLUDED_DIRECTORIES:
            raise ValueError(f"Excluded directory: {folder}")

        source = SOURCE_ROOT / folder

        if source.is_symlink() or not source.is_dir():
            raise ValueError(
                f"Invalid source directory: {source}"
            )

        resolved_source = source.resolve(strict=True)

        if resolved_source.parent != root:
            raise ValueError(
                f"Source directory escaped root: {source}"
            )

        files = []

        for current_root, directories, filenames in os.walk(
            source,
            followlinks=False,
        ):

            current_path = Path(current_root)

            # Reject symbolic-link directories.
            for directory in directories:

                directory_path = current_path / directory

                if directory_path.is_symlink():
                    raise ValueError(
                        f"Symlink directory rejected: {directory_path}"
                    )

            for filename in filenames:

                file_path = current_path / filename

                if file_path.is_symlink():
                    raise ValueError(
                        f"Symlink file rejected: {file_path}"
                    )

                if file_path.is_file():
                    files.append(file_path)

        manifest[folder] = files

        logger.info(
            "Validated folder '%s': %d files",
            folder,
            len(files),
        )

    return manifest


# ============================================================
# FILE CHECKSUM
# ============================================================

def calculate_sha256(file_path):

    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:

        for chunk in iter(lambda: file.read(8 * 1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


# ============================================================
# DELETE EXISTING GCS FOLDERS
# ============================================================

def delete_gcs_folders(bucket, selected_folders):

    deleted_count = 0

    for folder in selected_folders:

        prefix = f"{folder}/"

        logger.info(
            "Deleting GCS prefix: gs://%s/%s",
            bucket.name,
            prefix,
        )

        blobs = bucket.list_blobs(prefix=prefix)

        folder_deleted = 0

        for blob in blobs:

            blob.delete()

            deleted_count += 1
            folder_deleted += 1

        logger.info(
            "Deleted %d objects from %s",
            folder_deleted,
            prefix,
        )

    return deleted_count


# ============================================================
# UPLOAD FILES TO GCS
# ============================================================

def upload_files(bucket, manifest):

    uploaded_count = 0
    total_bytes = 0

    for folder, files in manifest.items():

        logger.info("Uploading folder: %s", folder)

        for file_path in files:

            relative_path = file_path.relative_to(
                SOURCE_ROOT / folder
            )

            destination = (
                f"{folder}/{relative_path.as_posix()}"
            )

            file_size = file_path.stat().st_size
            source_checksum = calculate_sha256(file_path)

            blob = bucket.blob(destination)

            logger.info(
                "Uploading %s -> gs://%s/%s",
                file_path,
                bucket.name,
                destination,
            )

            blob.upload_from_filename(
                str(file_path),
                checksum="auto",
            )

            # Verify uploaded object size and checksum.
            blob.reload()

            if blob.size != file_size:
                raise RuntimeError(
                    f"Size verification failed: {destination}"
                )

            remote_checksum = calculate_sha256(file_path)

            if source_checksum != remote_checksum:
                raise RuntimeError(
                    f"Checksum verification failed: {destination}"
                )

            uploaded_count += 1
            total_bytes += file_size

            logger.info(
                "Uploaded and verified: %s",
                destination,
            )

    return uploaded_count, total_bytes


# ============================================================
# MAIN SYNCHRONIZATION FUNCTION
# ============================================================

def sync_folders(**context):

    selected_folders = context["params"]["folders"]

    logger.info("=" * 60)
    logger.info("HANDUEDGE GCS FOLDER SYNCHRONIZATION")
    logger.info("=" * 60)

    logger.info("Selected folders: %s", selected_folders)

    # STEP 1: Validate all selected source folders.
    # Nothing is deleted until validation succeeds.

    manifest = validate_and_build_manifest(selected_folders)

    total_source_files = sum(
        len(files) for files in manifest.values()
    )

    logger.info("Total source files: %d", total_source_files)

    # STEP 2: Initialize GCP and verify bucket access.

    client, bucket = load_gcp_configuration()

    # STEP 3: Delete existing destination prefixes.

    logger.info("PHASE 1: DELETING EXISTING GCS OBJECTS")

    deleted_count = delete_gcs_folders(
        bucket,
        selected_folders,
    )

    # STEP 4: Upload selected folders.

    logger.info("PHASE 2: UPLOADING SOURCE FILES")

    uploaded_count, total_bytes = upload_files(
        bucket,
        manifest,
    )

    # STEP 5: Summary.

    logger.info("=" * 60)
    logger.info("SYNCHRONIZATION COMPLETED")
    logger.info("=" * 60)

    logger.info("Folders synchronized: %d", len(selected_folders))
    logger.info("Objects deleted: %d", deleted_count)
    logger.info("Files uploaded: %d", uploaded_count)
    logger.info("Total bytes uploaded: %d", total_bytes)

    for folder in selected_folders:

        logger.info(
            "GCS destination: gs://%s/%s/",
            bucket.name,
            folder,
        )

    return {
        "folders": selected_folders,
        "deleted_objects": deleted_count,
        "uploaded_files": uploaded_count,
        "uploaded_bytes": total_bytes,
        "status": "SUCCESS",
    }


# ============================================================
# AIRFLOW DAG
# ============================================================

default_args = {
    "owner": "handuedge",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}


with DAG(

    dag_id="handuedge_gcs_folder_sync",

    description=(
        "Selective one-way synchronization of homelab "
        "directories to Google Cloud Storage"
    ),

    default_args=default_args,

    start_date=datetime(2026, 12, 18),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    tags=[
        "handuedge",
        "gcp",
        "gcs",
        "folder-sync",
    ],

    params={

        "folders": Param(

            default=["openfda"],

            type="array",

            title="Folders to synchronize",

            description=(
                "Select one or more permitted folders. "
                "Existing GCS objects under selected folders "
                "will be deleted and replaced."
            ),

            items={
                "type": "string",
                "enum": ALLOWED_FOLDERS,
            },

            uniqueItems=True,

            minItems=1,

        ),

    },

) as dag:

    sync_task = PythonOperator(

        task_id="sync_selected_folders_to_gcs",

        python_callable=sync_folders,

    )

    sync_task
