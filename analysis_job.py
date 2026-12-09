"""Start the downstream Cloud Run Job after encoding finishes."""

import os

from google.cloud import run_v2

from config import PROJECT_ID


class AnalysisJobDispatchError(Exception):
    """The analysis Job execution could not be requested."""


def start_analysis_job(job_id: str, encoded_uri: str):
    """Request one analysis execution without waiting for it to finish."""
    region = os.getenv("ANALYSIS_JOB_REGION")
    job_name = os.getenv("ANALYSIS_JOB_NAME")
    if not region or not job_name:
        raise AnalysisJobDispatchError(
            "ANALYSIS_JOB_REGION and ANALYSIS_JOB_NAME must be set"
        )

    request = run_v2.RunJobRequest(
        name=f"projects/{PROJECT_ID}/locations/{region}/jobs/{job_name}",
        overrides=run_v2.RunJobRequest.Overrides(
            container_overrides=[
                run_v2.RunJobRequest.Overrides.ContainerOverride(
                    env=[
                        run_v2.EnvVar(name="JOB_ID", value=job_id),
                        run_v2.EnvVar(name="ENCODED_URI", value=encoded_uri),
                    ]
                )
            ],
            task_count=1,
        ),
    )

    try:
        return run_v2.JobsClient().run_job(request=request, retry=None, timeout=30)
    except Exception as exc:
        raise AnalysisJobDispatchError(
            f"Could not start analysis Job for {job_id}: {exc}"
        ) from exc
