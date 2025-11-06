import os
import shutil
import subprocess
import time
from uuid import uuid4

from celery import signals
from celery.utils.log import get_task_logger

from openrelik_common.logging import Logger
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
}

COMPATIBLE_INPUTS = {
    "data_types": [],
    "mime_types": ["text/plain"],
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
    output_files = []
    input_files = get_input_files(pipe_result, input_files or [], filter=COMPATIBLE_INPUTS)
    if not input_files:
        return create_task_result(
            output_files=output_files,
            workflow_id=workflow_id,
            command="",
        )

    # .openrelik-config 'hostname' key support
    prefix = ""
    config_item = next((f for f in input_files if f.get('display_name') == ".openrelik-config"), None)
    if config_item:
        try:
            with open(config_item.get('path'), "r", encoding="utf-8") as f:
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
        # need to move/rename .openrelik-config to the uuid and extension?
        config_passthrough_file = create_output_file(
            output_path,
            display_name=config_item.get('display_name'),
            data_type="openrelik:openrelik-config:openrelik-config",
        )
        # link file to location of new output_file
        os.link(config_item.get("path"), config_passthrough_file.path)
        # output our file
        output_files.append(config_passthrough_file.to_dict())

    # Create temporary directory and hard link files for processing
    temp_dir = os.path.join(output_path, uuid4().hex)
    os.mkdir(temp_dir)

    # One output file with all content in it
    output_file = create_output_file(
        output_path,
        display_name=f"{prefix}GENERICTEXT_output.csv",
        data_type="openrelik:txtfiletocsv:txtfiletocsv",
    )

    with open(output_file.path, mode='w', newline='', encoding='utf-8') as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(["filename", "filepath", "file_hash", "line_number", "line_content"])

        # don't run on the .openrelik-config file
        for file in (f for f in input_files if f.get('display_name') != ".openrelik-config"):
            filename = file.get('display_name')
            original_filepath = file.get('original_path')
            os.link(file.get("path"), f"{temp_dir}/{filename}")
            file_hash = file_short_hash(file.get("path"))
            with open(file.get("path"), 'r', encoding='utf-8', errors='replace') as f:
                                for line_num, line in enumerate(f, start=1):
                                    line_content = line.rstrip("\r\n")
                                    writer.writerow([
                                        filename,
                                        original_filepath,
                                        file_hash,
                                        line_num,
                                        line_content
                                    ])

    # Output file
    output_files.append(output_file.to_dict())

    # Remove temp directory
    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)

    return create_task_result(
        output_files=output_files,
        workflow_id=workflow_id,
        command="",
    )
