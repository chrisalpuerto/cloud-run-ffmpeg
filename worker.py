# Using for encoding on cloud runs

import json
import logging
import time
import base64
import os
from typing import Optional
from flask import Flask, request, jsonify

# Configure logging FIRST
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class NonRetryableError(Exception):
    """
    All failures are treated as permanent — no retries.
    Examples: invalid input, corrupt videos, FFmpeg failures, GCS errors.
    """
    pass


class EncodingCheckpointError(Exception):
    """The encoded output could not be recorded for a safe handoff."""

# import GCP libraries and initialize clients
from google.cloud import firestore
from gcs_utils import (download_from_gcs,
                        upload_to_gcs,
                        GCSError)
from analysis_job import AnalysisJobDispatchError, start_analysis_job
from ffmpeg_functions import encode, FFmpegError, VideoAlreadyOptimized
from config import PROJECT_ID

# Initialize GCP clients
db = firestore.Client(project=PROJECT_ID)

# Initialize Flask app
app = Flask(__name__)


def cleanup_temp_files(*file_paths):
    # clean up temporary files function
    for file_path in file_paths:
        if file_path and os.path.exists(file_path):
            try:
                os.unlink(file_path)
                logger.info(f"Cleaned up temp file: {file_path}")
            except Exception as e:
                logger.warning(f"Failed to clean up {file_path}: {e}")


def update_job_status(
    job_id: str,
    status: str,
    error: Optional[str] = None,
    clear_error: bool = False,
    **kwargs,
):
    # Update job status in Firestore with error handling
    try:
        job_ref = db.collection("jobs").document(job_id)
        update_data = {"status": status}

        if error:
            update_data["error"] = error
            update_data["failedAt"] = firestore.SERVER_TIMESTAMP
        elif clear_error:
            update_data["error"] = firestore.DELETE_FIELD
            update_data["failedAt"] = firestore.DELETE_FIELD

        update_data.update(kwargs)
        job_ref.update(update_data)
        logger.info(f"Job {job_id} status updated to: {status}")
    except Exception as e:
        logger.error(f"Failed to update job {job_id} status: {e}")

def update_job_encoded(job_id: str, output_uri: str, duration_sec: int):
    # Persist the output before dispatch so a redelivery can resume here.
    try:
        job_ref = db.collection("jobs").document(job_id)
        update_data = {
            "encoded_uri": output_uri,
            "videoGcsUri": output_uri,
            "encodedAt": firestore.SERVER_TIMESTAMP,
            "encodedCompletedAt": firestore.SERVER_TIMESTAMP,
            "encodingDurationSec": duration_sec,
            "status": "analysis_pending",
        }
        job_ref.update(update_data)
        logger.info(f"Job {job_id} encoded output recorded.")
    except Exception as e:
        raise EncodingCheckpointError(
            f"Failed to record encoded output for {job_id}: {e}"
        ) from e


def dispatch_analysis_job(job_id: str, encoded_uri: str):
    try:
        start_analysis_job(job_id, encoded_uri)
    except AnalysisJobDispatchError as exc:
        update_job_status(job_id, "analysis_dispatch_failed", error=str(exc))
        raise
    update_job_status(
        job_id,
        "processing",
        clear_error=True,
        analysisJobRequestedAt=firestore.SERVER_TIMESTAMP,
    )
    logger.info(f"[{job_id}] Analysis Job execution requested")

def check_job_idempotency(job_id: str) -> tuple[bool, str]:
    """
    Check if job has already been handled or is in progress.
    Returns (should_skip, current_status).
    """
    # Statuses that indicate job should not be processed again
    TERMINAL_STATUSES = {"done", "error", "cancelled", "failed"}
    IN_PROGRESS_STATUSES = {"queued", "encoding", "processing"}

    try:
        job_ref = db.collection("jobs").document(job_id)
        job_doc = job_ref.get()

        if not job_doc.exists:
            logger.warning(f"Job {job_id} not found in Firestore")
            return False, "not_found"

        job_data = job_doc.to_dict()
        status = job_data.get("status", "unknown")

        if status in TERMINAL_STATUSES:
            logger.info(f"Job {job_id} already in terminal status: {status}")
            return True, status

        if status in IN_PROGRESS_STATUSES:
            logger.info(f"Job {job_id} already in progress: {status}")
            return True, status

        return False, status

    except Exception as e:
        logger.error(f"Failed to check job {job_id} status: {e}")
        # On Firestore read failure, allow processing but log the issue
        return False, "unknown"



def process_encoding_job(data: dict):
    """
    Expected data format:
    {
        "jobId": "job-id-here",
        "input_uri": "gs://bucket/path/to/input.mov",
        "output_filename": "output.mp4"  // Optional, defaults to {jobId}_encoded.mp4
    }
    Output will be uploaded to: gs://{raw_bucket}/converted_uploads/{output_filename}
    Raises:
        NonRetryableError: For all failures (no retries)
    """
    job_id = None
    input_file = None
    output_file = None
    start_time = time.time()

    try:
        # Validate required fields - missing fields are permanent failures
        required_fields = ["jobId", "input_uri"]
        missing_fields = [f for f in required_fields if f not in data]
        if missing_fields:
            error_msg = f"Missing required fields: {missing_fields}"
            logger.error(error_msg)
            raise NonRetryableError(error_msg)

        job_id = data["jobId"]
        input_uri = data["input_uri"]

        curr_username = data.get("curr_username", "unknown_user")

        output_filename = data.get("output_filename", f"{job_id}_encoded.mp4")

        # Validate input_uri format
        if not input_uri.startswith("gs://"):
            error_msg = f"Invalid input_uri format: {input_uri}"
            logger.error(error_msg)
            raise NonRetryableError(error_msg)

        logger.info(f"Starting encoding job: {job_id}")
        logger.info(f"Input: {input_uri}")
        logger.info(f"Output filename: {output_filename}")

        # Update job status to ENCODING
        update_job_status(job_id, "encoding", encodingStartedAt=firestore.SERVER_TIMESTAMP)

        logger.info(f"{curr_username}: starting encoding job {job_id}")
        # Step 1: Download from GCS
        logger.info(f"[{job_id}] Step 1/3: Downloading from GCS...")
        try:
            input_file = download_from_gcs(input_uri)
            logger.info(f"[{job_id}] Downloaded to: {input_file}")
        except ValueError as e:
            # Invalid URI format - permanent failure
            raise NonRetryableError(f"Invalid GCS URI: {str(e)}")
        except GCSError as e:
            error_str = str(e).lower()
            # File not found is permanent; other GCS errors may be transient
            if "not found" in error_str or "404" in error_str:
                raise NonRetryableError(f"Source file not found: {str(e)}")
            raise NonRetryableError(f"GCS download failed: {str(e)}")

        # Step 2: Encode video (or skip if already optimized)
        logger.info(f"{curr_username}: starting step 2/3: ")
        logger.info(f"[{job_id}] Step 2/3: Encoding video...")
        output_file = f"/tmp/{job_id}_encoded.mp4"
        try:
            encode(input_file, output_file)
            logger.info(f"[{job_id}] Encoded to: {output_file}")
        except VideoAlreadyOptimized as e:
            # Video is already optimized - use the original input file
            logger.info(f"[{job_id}] {str(e)}")
            logger.info(f"[{job_id}] Using original input file instead of encoding")
            output_file = input_file  # Use input file as output
        except FileNotFoundError as e:
            # Input file disappeared - permanent failure
            raise NonRetryableError(f"Input file not found during encoding: {str(e)}")
        except FFmpegError as e:
            # FFmpeg failures are permanent - corrupt/unsupported video
            raise NonRetryableError(f"FFmpeg encoding failed: {str(e)}")

        # Step 3: Upload to GCS (to converted_uploads folder)
        logger.info(f"[{job_id}] Step 3/3: Uploading to GCS converted_uploads folder...")
        try:
            output_uri = upload_to_gcs(output_file, output_filename)
            logger.info(f"[{job_id}] Uploaded to: {output_uri}")
        except FileNotFoundError as e:
            # Output file disappeared - permanent failure
            raise NonRetryableError(f"Output file not found for upload: {str(e)}")
        except GCSError as e:
            raise NonRetryableError(f"GCS upload failed: {str(e)}")

        # Record the encoded output before requesting the downstream Job.
        duration = time.time() - start_time
        update_job_encoded(job_id, output_uri, int(duration))
        logger.info(f"[{job_id}] Encoding completed successfully in {duration:.2f}s")
        logger.info(f"{curr_username}: encoding successful for this user.")
        dispatch_analysis_job(job_id, output_uri)


    except EncodingCheckpointError as exc:
        update_job_status(job_id, "encoding_checkpoint_failed", error=str(exc))
        raise

    except (NonRetryableError, AnalysisJobDispatchError):
        raise

    except Exception as e:
        # Unclassified exceptions - treat as non-retryable to be safe
        error_msg = str(e)
        logger.error(f"[{job_id}] Unexpected error: {error_msg}", exc_info=True)
        raise NonRetryableError(f"Unexpected error: {error_msg}")

    finally:
        # Always clean up temp files safely
        try:
            if output_file and output_file == input_file:
                cleanup_temp_files(input_file)
            else:
                cleanup_temp_files(input_file, output_file)
        except Exception as cleanup_error:
            logger.warning(f"[{job_id}] Cleanup failed: {cleanup_error}")

"""
    Pub/Sub push format:
    {
        "message": {
            "data": "base64-encoded-json",
            "messageId": "...",
            "publishTime": "..."
        },
        "subscription": "..."
    }
"""
def job_ref_dict(job_id: str):
    return db.collection("jobs").document(job_id).get().to_dict()

@app.route('/encode', methods=['POST'])
def handle_pubsub_push():
    """
    HTTP 200 acknowledges a message. HTTP 503 retries a failed downstream
    Job launch without re-encoding an already uploaded video.
    """
    job_id = None

    try:
        # Verify request has Pub/Sub envelope
        logger.info("/encode endpoint hit")
        envelope = request.get_json()
        if not envelope:
            logger.error("No JSON body in request")
            return 'Bad Request: no JSON body', 400

        if 'message' not in envelope:
            logger.error("No message field in request")
            return 'Bad Request: no message field', 400

        # extract and decode message data
        message = envelope['message']
        message_id = message.get('messageId', 'unknown')

        if 'data' not in message:
            logger.error("No data field in message")
            return 'Bad Request: no data field', 400

        # decode base64 data
        try:
            message_data = base64.b64decode(message['data']).decode('utf-8')
            data = json.loads(message_data)
            logger.info(f"Received encoding job: {data} (messageId: {message_id})")
        except (json.JSONDecodeError, base64.binascii.Error) as e:
            logger.error(f"Invalid message data: {e}")
            return f'Bad Request: invalid message data - {str(e)}', 400

        job_id = data.get("jobId")
        # if variable == "service" then continue, else return 200
        if data.get("video_encoder") == "jobs":
            logging.info(f"Skipping, job is for cloud run jobs, not service, exiting")
            return jsonify({
                "status": "encoding_jobs",
            }), 200

        # early validation: job_id is required
        if not job_id:
            logger.error("Missing jobId in message data")
            return jsonify({'status': 'error', 'message': 'Missing jobId'}), 400

        job = job_ref_dict(job_id)
        if job is None:
            raise NonRetryableError(f"Job {job_id} not found in Firestore")

        if job.get("encoded_uri"):
            if job.get("analysisJobRequestedAt") or job.get("status") in {
                "processing", "done", "cancelled"
            }:
                return jsonify({"status": "already_dispatched", "jobId": job_id}), 200
            dispatch_analysis_job(job_id, job["encoded_uri"])
            return jsonify({"status": "processing", "jobId": job_id}), 200
        # Check if job has already been handled using idempotency check
        should_skip, current_status = check_job_idempotency(job_id)

        if should_skip:
            if current_status == "encoding":
                # Another request may still be encoding; redeliver until it
                # records an output or a terminal failure.
                return jsonify({
                    'status': 'encoding_in_progress', 'jobId': job_id
                }), 503
            logger.info(f"Job {job_id} already handled (status: {current_status}). ACKing message.")
            return jsonify({
                'status': 'already_handled',
                'jobId': job_id,
                'currentStatus': current_status
            }), 200

        # legacy status checks from message payload (for backwards compatibility)
        if data.get("status") in ["done", "error", "cancelled", "failed"]:
            logger.info(f"Job {job_id} has terminal status in payload: {data.get('status')}")
            return jsonify({
                'status': 'no_action',
                'jobId': job_id,
                'reason': f"payload status is {data.get('status')}"
            }), 200

        # process the encoding job
        process_encoding_job(data)

        # Success - return 200 to ACK message
        return jsonify({'status': 'processing', 'jobId': job_id}), 200

    except (AnalysisJobDispatchError, EncodingCheckpointError) as e:
        logger.error(f"[{job_id}] Retryable handoff error: {e}", exc_info=True)
        return jsonify({
            'status': 'handoff_retry',
            'jobId': job_id,
            'message': str(e),
        }), 503

    except NonRetryableError as e:
        error_msg = str(e)
        logger.error(f"[{job_id}] Error: {error_msg}")

        if job_id:
            update_job_status(job_id, "error", error=error_msg)

        return jsonify({
            'status': 'error',
            'jobId': job_id,
            'message': error_msg,
        }), 200

    except Exception as e:
        # Unexpected error - treat as non-retryable to be safe
        error_msg = str(e)
        logger.error(f"[{job_id}] Unexpected error: {error_msg}", exc_info=True)

        if job_id:
            update_job_status(job_id, "error", error=f"Unexpected: {error_msg}")

        # ACK to prevent retry storms from unknown errors
        return jsonify({
            'status': 'unexpected_error',
            'jobId': job_id,
            'message': error_msg,
            'retryable': False
        }), 200

@app.route('/', methods=['GET'])
@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint for Cloud Run"""
    return 'OK', 200

# running flask app here for pub sub subscription
# cloud Run will route HTTP requests to this Flask app
if __name__ == "__main__":
    # Pub/Sub push subscription will POST to /encode endpoint.
    port = int(os.environ.get("PORT", 8080))

    logger.info("=" * 60)
    logger.info("FFmpeg Encoding Worker Starting (PUSH mode)")
    logger.info(f"Project ID: {PROJECT_ID}")
    logger.info(f"Port: {port}")
    logger.info("Push endpoint: /encode")
    logger.info("Health check: / or /health")
    logger.info("=" * 60)

    # Run Flask app
    # Cloud Run manages the lifecycle, no need for signal handlers
    app.run(
        host="0.0.0.0",
        port=port,
        debug=False,  # Always False in production
        threaded=True  # Handle multiple requests concurrently
    )
