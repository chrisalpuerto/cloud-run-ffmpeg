import base64
import importlib
import json
import sys

import pytest
from google.cloud import firestore, storage

import analysis_job
from config import PROJECT_ID


class FakeDocument:
    def __init__(self, data):
        self.data = data

    def get(self):
        return self

    @property
    def exists(self):
        return True

    def to_dict(self):
        return dict(self.data)

    def update(self, fields):
        for key, value in fields.items():
            if value is firestore.DELETE_FIELD:
                self.data.pop(key, None)
            else:
                self.data[key] = value


class FakeFirestore:
    def __init__(self, data):
        self.document_ref = FakeDocument(data)

    def collection(self, name):
        assert name == "jobs"
        return self

    def document(self, job_id):
        assert job_id == "video-1"
        return self.document_ref


@pytest.fixture
def worker(monkeypatch):
    db = FakeFirestore({"status": "queued_encoding"})
    monkeypatch.setattr(firestore, "Client", lambda **kwargs: db)
    monkeypatch.setattr(storage, "Client", lambda **kwargs: object())
    sys.modules.pop("worker", None)
    sys.modules.pop("gcs_utils", None)
    module = importlib.import_module("worker")
    module.test_db = db
    yield module
    sys.modules.pop("worker", None)
    sys.modules.pop("gcs_utils", None)


def test_run_job_passes_video_to_one_task(monkeypatch):
    monkeypatch.setenv("ANALYSIS_JOB_REGION", "us-central1")
    monkeypatch.setenv("ANALYSIS_JOB_NAME", "analyze-video")
    captured = {}

    class FakeJobsClient:
        def run_job(self, request, retry, timeout):
            captured["request"] = request
            assert retry is None
            assert timeout == 30
            return "requested"

    monkeypatch.setattr(analysis_job.run_v2, "JobsClient", FakeJobsClient)
    assert analysis_job.start_analysis_job("video-1", "gs://videos/encoded.mp4") == "requested"

    request = captured["request"]
    assert request.name == f"projects/{PROJECT_ID}/locations/us-central1/jobs/analyze-video"
    assert request.overrides.task_count == 1
    assert [(item.name, item.value) for item in request.overrides.container_overrides[0].env] == [
        ("JOB_ID", "video-1"),
        ("ENCODED_URI", "gs://videos/encoded.mp4"),
    ]


def test_encoded_video_is_saved_before_analysis_dispatch(worker, monkeypatch, tmp_path):
    input_path = tmp_path / "input.mov"
    input_path.write_bytes(b"video")
    monkeypatch.setattr(worker, "download_from_gcs", lambda uri: str(input_path))
    monkeypatch.setattr(worker, "encode", lambda source, target: None)
    monkeypatch.setattr(worker, "upload_to_gcs", lambda path, name: "gs://videos/encoded.mp4")
    captured = []

    def fake_start(job_id, uri):
        captured.append((job_id, uri, worker.test_db.document_ref.data["encoded_uri"]))

    monkeypatch.setattr(worker, "start_analysis_job", fake_start)
    worker.process_encoding_job({"jobId": "video-1", "input_uri": "gs://videos/input.mov"})

    assert captured == [("video-1", "gs://videos/encoded.mp4", "gs://videos/encoded.mp4")]
    assert worker.test_db.document_ref.data["status"] == "processing"


def test_redelivery_retries_dispatch_without_reencoding(worker, monkeypatch):
    worker.test_db.document_ref.data.update({
        "status": "analysis_dispatch_failed",
        "encoded_uri": "gs://videos/encoded.mp4",
    })
    monkeypatch.setattr(worker, "process_encoding_job", lambda data: pytest.fail("re-encoded video"))
    attempts = []

    def fake_start(job_id, uri):
        attempts.append((job_id, uri))
        if len(attempts) == 1:
            raise analysis_job.AnalysisJobDispatchError("API unavailable")

    monkeypatch.setattr(worker, "start_analysis_job", fake_start)
    payload = base64.b64encode(json.dumps({"jobId": "video-1"}).encode()).decode()
    envelope = {"message": {"data": payload}}
    client = worker.app.test_client()

    assert client.post("/encode", json=envelope).status_code == 503
    assert client.post("/encode", json=envelope).status_code == 200
    assert "error" not in worker.test_db.document_ref.data
    assert client.post("/encode", json=envelope).json["status"] == "already_dispatched"
    assert attempts == [
        ("video-1", "gs://videos/encoded.mp4"),
        ("video-1", "gs://videos/encoded.mp4"),
    ]


def test_failed_initial_launch_retries_from_saved_output(worker, monkeypatch, tmp_path):
    input_path = tmp_path / "input.mov"
    input_path.write_bytes(b"video")
    conversions = []
    monkeypatch.setattr(worker, "download_from_gcs", lambda uri: str(input_path))
    monkeypatch.setattr(worker, "encode", lambda source, target: conversions.append(target))
    monkeypatch.setattr(worker, "upload_to_gcs", lambda path, name: "gs://videos/encoded.mp4")
    attempts = []

    def fake_start(job_id, uri):
        attempts.append((job_id, uri))
        if len(attempts) == 1:
            raise analysis_job.AnalysisJobDispatchError("API unavailable")

    monkeypatch.setattr(worker, "start_analysis_job", fake_start)
    payload = base64.b64encode(json.dumps({
        "jobId": "video-1", "input_uri": "gs://videos/input.mov"
    }).encode()).decode()
    client = worker.app.test_client()
    envelope = {"message": {"data": payload}}

    assert client.post("/encode", json=envelope).status_code == 503
    assert worker.test_db.document_ref.data["encoded_uri"] == "gs://videos/encoded.mp4"
    assert client.post("/encode", json=envelope).status_code == 200
    assert len(conversions) == 1
    assert len(attempts) == 2
