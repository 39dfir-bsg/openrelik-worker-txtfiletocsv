import os
import shutil
import subprocess
import time
from uuid import uuid4
from pathlib import Path

from celery import signals
from celery.utils.log import get_task_logger

from openrelik_common.logging import Logger
from openrelik_worker_common.archive_utils import extract_archive
from openrelik_worker_common.file_utils import create_output_file
from openrelik_worker_common.task_utils import create_task_result, get_input_files

import yaml
import csv
import hashlib
from pathvalidate import sanitize_filename

from .app import celery

# Task name used to register and route the task to the correct queue.
TASK_NAME = "openrelik-worker-txtfiletocsv.tasks.txtfiletocsv"

# Task metadata for registration in the core system.
TASK_METADATA = {
    "display_name": "Txt File to CSV ",
    "description": "Smashes text files together into a csv format",
    "task_config": [
    {
        "name": "file_filter",
        "label": "Select files (glob patterns) to extract",
        "description": "A comma separated list of filenames to extract. Glob patterns are supported. Example: *.txt, *.evtx",
        "type": "text",
        "required": True,
    },
    {
        "name": "archive_password",
        "label": "Password for the input archives",
        "description": "The password needed to extract the input archives",
        "type": "text",
        "required": False,
    },
],
}

log_root = Logger()
logger = log_root.get_logger(__name__, get_task_logger(__name__))

@signals.task_prerun.connect
def on_task_prerun(sender, task_id, task, args, kwargs, **_):
    log_root.bind(
        task_id=task_id,
        task_name=task.name,
        worker_name=TASK_METADATA.get("display_name"),
    )

def file_short_hash(path, length=8):
    """Compute a short SHA256 hash for the file (default 8 hex chars)."""
    try:
        hasher = hashlib.sha256()
        with open(path, 'rb') as f:
            for chunk in iter(lambda: f.read(8192), b''):
                hasher.update(chunk)
        return hasher.hexdigest()[:length]
    except Exception as e:
        print(f"⚠️ Could not hash {path}: {e}")
        return "ERROR"

@celery.task(bind=True, name=TASK_NAME, metadata=TASK_METADATA)
def txtfiletocsv(
    self,
    pipe_result=None,
    input_files=[],
    output_path=None,
    workflow_id=None,
    task_config={},
) -> str:

    log_root.bind(workflow_id=workflow_id)
    logger.info(f"Starting {TASK_NAME} for workflow {workflow_id}")
    archive_password = task_config.get("archive_password", None)
    file_filters = task_config.get("file_filter") or []
    if file_filters:
        file_filters = file_filters.split(",")
    print(f"File filters: {str(file_filters)}")
    archive_password = task_config.get("archive_password", None)

    output_files = []
    task_files = []
    input_files = get_input_files(pipe_result, input_files or [])
    if not input_files:
        return create_task_result(
            output_files=output_files,
            workflow_id=workflow_id,
            command="",
        )

    # Support openrelik-config.zip -> .openrelik-hostname
    prefix = ""
    # Extract openrelik-config.zip
    if (config_item := next((f for f in input_files if f.get('display_name') == "openrelik-config.zip"), None)):
        log_file = create_output_file(
            output_path,
            display_name=f"extract_archives_{config_item.get('display_name')}.log",
        )
        try:
            (command_string, export_directory) = extract_archive(
                config_item, output_path, log_file.path, ["*.openrelik-config"], archive_password
            )
        except Exception as e:
            logger.error(f"extract_archive on openrelik-config.zip failed: {e}")
            raise

        logger.info(f"Executed extract_archive command: {command_string}")

        if os.path.isfile(log_file.path):
            task_files.append(log_file.to_dict())

        export_directory_path = Path(export_directory)
        extracted_files = [
            file for file in export_directory_path.glob("**/*") if file.is_file()
        ]

        config_item = next((f for f in extracted_files if f.name == ".openrelik-config"), None)
        if config_item:
            try:
                with open(config_item.absolute(), "r", encoding="utf-8") as f:
                    config_data = yaml.safe_load(f)

                if isinstance(config_data, dict) and "hostname" in config_data:
                    raw_hostname = str(config_data["hostname"]).strip()
                    prefix = f"{sanitize_filename(raw_hostname)}_"
                else:
                    logger.info("No 'hostname' key found in .openrelik-config file.")

            except yaml.YAMLError:
                logger.error(".openrelik-config is not a valid YAML file.")
            except Exception as e:
                logger.error(f"Error reading .openrelik-config: {e}")
                    # Pass through .openrelik-config as an output
            config_passthrough_file = create_output_file(
                output_path,
                display_name=config_item.name,
                data_type="openrelik:openrelik-config:openrelik-config",
            )
            # link file to location of new output_file
            os.link(config_item.absolute(), config_passthrough_file.path)
            # output our file
            output_files.append(config_passthrough_file.to_dict())
            print(f"Config file read and passthrough completed")

    # Grab non config file
    non_config_files = [f for f in input_files if f.get('display_name') != "openrelik-config.zip"]
    if len(non_config_files) != 1:
        logger.error(f"more than one zip file provided to extract (ignoring any openrelik-config.zip files)")
        raise ValueError("Expected exactly one non-config ZIP file to extract")

    # One output file with all content in it
    output_file = create_output_file(
        output_path,
        display_name=f"{prefix}GENERICTEXT_output.csv",
        data_type="openrelik:txtfiletocsv:txtfiletocsv",
    )

    # Extract non config files
    for input_file in non_config_files:
        log_root.bind(input_file=input_file)
        logger.info(f"Processing {input_file}")

        log_file = create_output_file(
            output_path,
            display_name=f"extract_archives_{input_file.get('display_name')}.log",
        )

        try:
            (command_string, export_directory) = extract_archive(
                input_file, output_path, log_file.path, file_filters, archive_password
            )
            print(f"Archive extracted")
        except Exception as e:
            logger.error(f"extract_archive failed: {e}")
            raise

        logger.info(f"Executed extract_archive command: {command_string}")

        if os.path.isfile(log_file.path):
            task_files.append(log_file.to_dict())

        export_directory_path = Path(export_directory)
        extracted_files = [
            file for file in export_directory_path.glob("**/*") if file.is_file()
        ]
        print(f"Found extracted files {str(extracted_files)}")

    with open(output_file.path, mode='w', newline='', encoding='utf-8') as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["filename", "filepath", "file_hash", "line_number", "line_content"])

        # get file list from glob
        for file in extracted_files:
            print(f"CSVing file: {file.name}")
            filename = file.name
            original_path = str(file.relative_to(export_directory_path))
            file_hash = file_short_hash(file.absolute())
            with open(file.absolute(), 'r', encoding='utf-8', errors='replace') as f:
                                for line_num, line in enumerate(f, start=1):
                                    line_content = line.rstrip("\r\n")
                                    writer.writerow([
                                        filename,
                                        original_path,
                                        file_hash,
                                        line_num,
                                        line_content
                                    ])

    # Output file
    output_files.append(output_file.to_dict())

    return create_task_result(
        output_files=output_files,
        task_files=task_files,
        workflow_id=workflow_id,
        command="",
    )
