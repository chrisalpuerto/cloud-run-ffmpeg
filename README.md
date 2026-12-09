# Cloud video encoder

This Cloud Run **service** receives encoding requests through a Pub/Sub push
subscription at `POST /encode`. It downloads the source video from GCS, converts
it to H.264 MP4 with FFmpeg, uploads the result to GCS, and starts one execution
of an existing Cloud Run **Job v2** for downstream analysis. The video stays in
GCS; the Job receives its URI and the application job ID as environment
overrides.

```
Upload → GCS → Pub/Sub → encoder service → encoded MP4 in GCS
                                               ↓
                                       analysis Cloud Run Job
```

## Required configuration

Set these on the **encoder Cloud Run service**:

| Variable | Purpose |
| --- | --- |
| `ANALYSIS_JOB_NAME` | Name of the already deployed analysis Cloud Run Job. Required. |
| `ANALYSIS_JOB_REGION` | Region containing that Job. Required at runtime; the deploy workflow defaults it to `us-central1`. |
| `GCP_PROJECT_ID` | Project containing the Job and Firestore data. The code currently defaults to `hooptuber-dev-1234`; set it explicitly in deployments. |
| `GCS_RAW_BUCKET` | Bucket used for encoded output under `converted_uploads/`. The code has a development default. |

`FFMPEG_PRESET`, `FFMPEG_CRF`, and `TARGET_HEIGHT` are optional encoding settings
defined in `config.py`.

The GitHub Actions deployment uses repository variables `ANALYSIS_JOB_NAME`
(required) and `ANALYSIS_JOB_REGION` (optional, defaults to the service region).
It sets the corresponding service environment variables along with
`GCP_PROJECT_ID`. The `PROJECT_ID` in the workflow is a runner variable; it is
passed into the deployed service explicitly.

Grant the **encoder service account**
`roles/run.jobsExecutorWithOverrides` on the analysis Job. This role permits
starting executions with per-video `JOB_ID` and `ENCODED_URI` overrides. The
analysis Job's service account needs GCS read access to the encoded output and
whatever permissions its processing and Firestore updates require. The Job's
container must read `JOB_ID` and `ENCODED_URI` and exit when processing is done.

The input Pub/Sub push subscription and its permission to invoke the encoder
service remain necessary. The downstream analysis Pub/Sub topic/subscription
are no longer used by this encoder.

## Handoff and retries

The encoder stores `encoded_uri` and `videoGcsUri` in Firestore before calling
the Cloud Run Jobs v2 API. If that call fails, `/encode` returns HTTP 503 so
Pub/Sub redelivers the message. On redelivery, the stored `encoded_uri` lets the
encoder retry only the analysis Job launch. Once the API accepts the request,
the service records `processing` and returns HTTP 200. The API call starts
the Job; it does not wait for analysis to finish. The analysis Job should update
the final processing status and be idempotent for a given `JOB_ID`, since
redelivery or an uncertain API response can start duplicate executions.

Conversion failures are still recorded as `error` and acknowledged. Checkpoint
failures return HTTP 503 for retry. Configure the Pub/Sub subscription's retry
policy and dead-letter handling to match the desired recovery window.

## Build and test

```bash
docker build -t video-encoder .
python -m pytest -q
```

The Docker build context excludes local `.env`, `secrets`, virtual environments,
Git metadata, and tests through `.dockerignore`.
