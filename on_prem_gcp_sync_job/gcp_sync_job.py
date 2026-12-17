
import os
import json
import hashlib
import logging
import tempfile

from pathlib import Path
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from google.cloud import storage
from google.oauth2 import service_account


# ============================================================
# CONFIGURATION
# ============================================================

DAG_ID = "gcs_folder_sync"

SOURCE_ROOT = Path("/DATA/Media/programs_and_routines")

CONFIG_DIR = SOURCE_ROOT / "service_acct_creds"
CONFIG_FILE = CONFIG_DIR / "gcp_config.json"

ALLOWED_FOLDERS = [
    "eci_affidavit",
    "imf_data",
    "openfda",
    "who_gho",
    "worldbank_data360",
    "yt_crop_download",
]

EXCLUDED_DIRECTORIES = {
    "service_acct_creds",
}

CHUNK_SIZE = 8 * 1024 * 1024

logger = logging.getLogger(__name__)


# ============================================================
# GCP CONFIGURATION
# ============================================================

def load_gcp_configuration():

    logger.info("Loading GCP configuration")

    if not CONFIG_FILE.is_file():
        raise FileNotFoundError(
            f"GCP configuration not found: {CONFIG_FILE}"
        )

    if CONFIG_FILE.is_symlink():
        raise ValueError("GCP configuration cannot be a symlink.")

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
        for value in [
            project_id,
            bucket_name,
            credentials_filename,
        ]
    ):
        raise ValueError(
            "GCP configuration contains empty or invalid values."
        )

    # Prevent path traversal.
    if Path(credentials_filename).name != credentials_filename:
        raise ValueError("Invalid credentials filename.")

    if credentials_filename == CONFIG_FILE.name:
        raise ValueError(
            "Configuration file cannot be used as credentials."
        )

    credentials_file = CONFIG_DIR / credentials_filename

    if credentials_file.is_symlink():
        raise ValueError(
            "Credentials file cannot be a symbolic link."
        )

    if not credentials_file.is_file():
        raise FileNotFoundError(
            f"Credentials file not found: {credentials_file}"
        )

    credentials = (
        service_account.Credentials.from_service_account_file(
            str(credentials_file)
        )
    )

    client = storage.Client(
        project=project_id,
        credentials=credentials,
    )

    bucket = client.bucket(bucket_name)

    # Verify access before any destructive operation.
    bucket.reload()

    logger.info("GCP project: %s", project_id)
    logger.info("GCS bucket: %s", bucket.name)

    return client, bucket


# ============================================================
# ARGUMENT VALIDATION
# ============================================================

def get_selected_folders(context):

    dag_run = context.get("dag_run")

    run_config = (
        dag_run.conf or {}
        if dag_run
        else {}
    )

    # Manual trigger configuration takes priority.
    if "folders" in run_config:
        selected_folders = run_config["folders"]
    else:
        selected_folders = context["params"].get(
            "folders",
            ["openfda"],
        )

    if not isinstance(selected_folders, list):
        raise ValueError(
            "'folders' must be a JSON array."
        )

    if not selected_folders:
        raise ValueError(
            "At least one folder must be selected."
        )

    if not all(
        isinstance(folder, str) and folder.strip()
        for folder in selected_folders
    ):
        raise ValueError(
            "Every folder must be a non-empty string."
        )

    if len(selected_folders) != len(set(selected_folders)):
        raise ValueError(
            "Duplicate folder selections are not allowed."
        )

    invalid = set(selected_folders) - set(ALLOWED_FOLDERS)

    if invalid:
        raise ValueError(
            f"Invalid folder selection: {sorted(invalid)}"
        )

    for folder in selected_folders:

        if folder in EXCLUDED_DIRECTORIES:
            raise ValueError(
                f"Excluded directory: {folder}"
            )

    return selected_folders


# ============================================================
# SOURCE VALIDATION AND MANIFEST
# ============================================================

def validate_and_build_manifest(selected_folders):

    logger.info("Validating source directories")

    root = SOURCE_ROOT.resolve(strict=True)

    if not root.is_dir():
        raise NotADirectoryError(root)

    manifest = {}

    for folder in selected_folders:

        source = SOURCE_ROOT / folder

        if source.is_symlink():
            raise ValueError(
                f"Symlink source rejected: {source}"
            )

        if not source.is_dir():
            raise NotADirectoryError(
                f"Source directory not found: {source}"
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

            directories.sort()
            filenames.sort()

            for filename in filenames:

                file_path = current_path / filename

                if file_path.is_symlink():
                    raise ValueError(
                        f"Symlink file rejected: {file_path}"
                    )

                if file_path.is_file():
                    files.append(file_path)

        if not files:
            raise ValueError(
                f"No files found in selected folder: {folder}. "
                "Aborting to protect existing GCS objects."
            )

        manifest[folder] = files

        logger.info(
            "Validated folder: %s | Files: %d",
            folder,
            len(files),
        )

    return manifest


# ============================================================
# SHA256 CHECKSUM
# ============================================================

def calculate_sha256(file_object):

    sha256 = hashlib.sha256()

    file_object.seek(0)

    for chunk in iter(
        lambda: file_object.read(CHUNK_SIZE),
        b"",
    ):
        sha256.update(chunk)

    return sha256.hexdigest()


def calculate_file_sha256(file_path):

    with file_path.open("rb") as file:
        return calculate_sha256(file)


# ============================================================
# DELETE EXISTING GCS OBJECTS
# ============================================================

def delete_gcs_folders(bucket, selected_folders):

    logger.warning(
        "Starting deletion of selected GCS prefixes"
    )

    deleted_count = 0

    for folder in selected_folders:

        prefix = f"{folder}/"

        logger.warning(
            "Deleting: gs://%s/%s",
            bucket.name,
            prefix,
        )

        folder_deleted = 0

        for blob in bucket.list_blobs(prefix=prefix):

            blob.delete()

            deleted_count += 1
            folder_deleted += 1

        logger.info(
            "Deleted %d objects from %s",
            folder_deleted,
            prefix,
        )

    logger.info(
        "Total GCS objects deleted: %d",
        deleted_count,
    )

    return deleted_count


# ============================================================
# UPLOAD AND REMOTE CHECKSUM VERIFICATION
# ============================================================

def upload_files(bucket, manifest):

    uploaded_count = 0
    total_bytes = 0

    for folder, files in manifest.items():

        logger.info(
            "Uploading folder: %s",
            folder,
        )

        for file_path in files:

            relative_path = file_path.relative_to(
                SOURCE_ROOT / folder
            )

            destination = (
                f"{folder}/{relative_path.as_posix()}"
            )

            file_size = file_path.stat().st_size

            # Calculate actual source SHA256.
            source_checksum = calculate_file_sha256(
                file_path
            )

            blob = bucket.blob(destination)

            logger.info(
                "Uploading: %s -> gs://%s/%s",
                file_path,
                bucket.name,
                destination,
            )

            # GCS upload with automatic transfer checksum.
            blob.upload_from_filename(
                str(file_path),
                checksum="auto",
            )

            # Refresh object metadata.
            blob.reload()

            if blob.size != file_size:
                raise RuntimeError(
                    f"Size verification failed: {destination}"
                )

            # Download remote object into a temporary file.
            # This verifies the actual stored content.
            with tempfile.TemporaryFile(mode="w+b") as remote_file:

                blob.download_to_file(
                    remote_file,
                    checksum="auto",
                )

                remote_checksum = calculate_sha256(
                    remote_file
                )

            if source_checksum != remote_checksum:
                raise RuntimeError(
                    f"SHA256 verification failed: {destination}"
                )

            uploaded_count += 1
            total_bytes += file_size

            logger.info(
                "UPLOAD VERIFIED: %s | Size: %d bytes",
                destination,
                file_size,
            )

    return uploaded_count, total_bytes


# ============================================================
# MAIN SYNCHRONIZATION FUNCTION
# ============================================================

def sync_folders(**context):

    logger.info("=" * 70)
    logger.info("HANDUEDGE GCS FOLDER SYNCHRONIZATION")
    logger.info("=" * 70)

    dag_run = context.get("dag_run")

    logger.info(
        "DAG Run ID: %s",
        dag_run.run_id if dag_run else "N/A",
    )

    # STEP 1: Read and validate arguments.

    selected_folders = get_selected_folders(context)

    logger.info(
        "Selected folders: %s",
        selected_folders,
    )

    # STEP 2: Validate every source folder.
    # No GCS modifications happen before this completes.

    manifest = validate_and_build_manifest(
        selected_folders
    )

    total_source_files = sum(
        len(files)
        for files in manifest.values()
    )

    total_source_bytes = sum(
        file.stat().st_size
        for files in manifest.values()
        for file in files
    )

    logger.info(
        "Total source files: %d",
        total_source_files,
    )

    logger.info(
        "Total source size: %d bytes",
        total_source_bytes,
    )

    # STEP 3: Initialize GCP and verify bucket access.

    client, bucket = load_gcp_configuration()

    # STEP 4: Delete existing destination prefixes.

    logger.warning("=" * 70)
    logger.warning("PHASE 1: DELETING EXISTING GCS OBJECTS")
    logger.warning("=" * 70)

    deleted_count = delete_gcs_folders(
        bucket,
        selected_folders,
    )

    # STEP 5: Upload files.

    logger.info("=" * 70)
    logger.info("PHASE 2: UPLOADING SOURCE FILES")
    logger.info("=" * 70)

    uploaded_count, total_bytes = upload_files(
        bucket,
        manifest,
    )

    # STEP 6: Verify completion.

    if uploaded_count != total_source_files:
        raise RuntimeError(
            f"Upload count mismatch. "
            f"Expected: {total_source_files}, "
            f"Uploaded: {uploaded_count}"
        )

    # STEP 7: Summary.

    logger.info("=" * 70)
    logger.info("SYNCHRONIZATION COMPLETED SUCCESSFULLY")
    logger.info("=" * 70)

    logger.info(
        "Folders synchronized: %d",
        len(selected_folders),
    )

    logger.info(
        "Objects deleted: %d",
        deleted_count,
    )

    logger.info(
        "Files uploaded and verified: %d",
        uploaded_count,
    )

    logger.info(
        "Total bytes uploaded: %d",
        total_bytes,
    )

    for folder in selected_folders:

        logger.info(
            "Destination: gs://%s/%s/",
            bucket.name,
            folder,
        )

    logger.info("=" * 70)

    return {
        "folders": selected_folders,
        "deleted_objects": deleted_count,
        "uploaded_files": uploaded_count,
        "uploaded_bytes": total_bytes,
        "status": "SUCCESS",
    }


# ============================================================
# AIRFLOW DEFAULT ARGUMENTS
# ============================================================

default_args = {

    "owner": "handuedge",

    "depends_on_past": False,

    "retries": 1,

    "retry_delay": timedelta(minutes=3),

}


# ============================================================
# AIRFLOW DAG DEFINITION
# ============================================================

with DAG(

    dag_id=DAG_ID,

    description=(
        "Selective one-way synchronization of homelab "
        "directories to Google Cloud Storage"
    ),

    default_args=default_args,

    # Explicit UTC timezone and a date safely in the past.
    start_date=pendulum.datetime(
        2026,
        12,
        1,
        tz="UTC",
    ),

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

        execution_timeout=timedelta(hours=12),

    )

