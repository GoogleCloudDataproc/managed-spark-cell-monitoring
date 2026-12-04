# -*- coding: utf-8 -*-
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Tests for Managed Spark Cell Monitoring widget backend."""

import json
import pathlib
import re
import threading
from unittest import mock

import managed_spark_cell_monitoring
import managed_spark_cell_monitoring.widget as widget_module
from managed_spark_cell_monitoring.widget import ManagedSparkCellWidget


def test_widget_initialization():
  """Test that widget initializes with proper traits and global state."""
  widget = ManagedSparkCellWidget(
      run_id="run-123",
      session_id="sess-456",
      spark_ui_url="https://console.cloud.google.com/dataproc",
  )

  assert widget.run_id == "run-123"
  assert widget.session_id == "sess-456"
  assert widget.spark_ui_url == "https://console.cloud.google.com/dataproc"
  assert widget.cell_finished is False
  assert widget.active_jobs_count == 0
  assert widget_module.ACTIVE_WIDGET is widget
  assert "managed-spark-cell-widget" in widget._dom_classes


def test_append_event_sends_sequence():
  """Test that append_event calls send with the sequence number payload."""
  widget = ManagedSparkCellWidget(run_id="run-1", session_id="sess-1")
  widget.send = mock.MagicMock()

  event_payload = {"some": "data"}
  widget.append_event(event_payload, sequence=5)

  widget.send.assert_called_once_with(
      {"type": "spark_event", "data": {"some": "data"}, "sequence": 5}
  )
  assert len(widget.event_history) == 1
  assert widget.event_history[0] == {"sequence": 5, "data": {"some": "data"}}


def test_append_event_respects_max_history():
  """Test that event_history is bounded by max_history_events."""
  widget = ManagedSparkCellWidget(
      run_id="run-1", session_id="sess-1", max_history_events=3
  )
  for i in range(1, 6):
    widget.append_event({"event_id": i}, sequence=i)

  assert len(widget.event_history) == 3
  assert [item["sequence"] for item in widget.event_history] == [3, 4, 5]


def test_handle_request_history():
  """Test that request_history comm message returns matching replay_events."""
  widget = ManagedSparkCellWidget(run_id="run-1", session_id="sess-1")
  widget.send = mock.MagicMock()

  for i in range(1, 6):
    widget.append_event({"data": f"msg-{i}"}, sequence=i)

  widget.send.reset_mock()

  # Request range from 2 to 4
  widget._handle_frontend_message(
      widget, {"type": "request_history", "from_sequence": 2, "to_sequence": 4}
  )

  widget.send.assert_called_once_with({
      "type": "replay_events",
      "from_sequence": 2,
      "events": [
          {"sequence": 2, "data": {"data": "msg-2"}},
          {"sequence": 3, "data": {"data": "msg-3"}},
          {"sequence": 4, "data": {"data": "msg-4"}},
      ],
  })


def test_cleanup_preserves_history_until_unmount():
  """Test that post-cell cleanup resets ACTIVE_WIDGET while preserving history until unmount."""
  widget = ManagedSparkCellWidget(run_id="run-1", session_id="sess-1")
  widget.append_event({"test": 1}, sequence=1)
  assert len(widget.event_history) == 1

  # Post-cell cleanup keeps history so queued request_history comm messages can be served
  widget.cleanup()
  assert len(widget.event_history) == 1
  assert widget_module.ACTIVE_WIDGET is None

  # Unmount clears history
  widget._handle_frontend_message(widget, {"type": "widget_unmount"})
  assert len(widget.event_history) == 0


def test_cell_finished_is_synced_to_frontend():
  """Test that cell_finished is a synced trait so the frontend sees it."""
  widget = ManagedSparkCellWidget(run_id="run-1", session_id="sess-1")
  assert widget.traits()["cell_finished"].metadata.get("sync") is True

  widget.send_state = mock.MagicMock()
  widget.cell_finished = True
  widget.send_state.assert_called_with(key="cell_finished")


def test_version_consistency_across_files():
  """Test that Python, JS, and Scala version strings stay in lockstep."""
  repo_root = pathlib.Path(__file__).resolve().parent.parent
  pyproject = (repo_root / "pyproject.toml").read_text(encoding="utf-8")
  init_py = (
      repo_root / "managed_spark_cell_monitoring" / "__init__.py"
  ).read_text(encoding="utf-8")
  build_sbt = (repo_root / "scala" / "build.sbt").read_text(encoding="utf-8")
  package_json = json.loads(
      (repo_root / "js" / "package.json").read_text(encoding="utf-8")
  )

  pyproject_ver = re.search(
      r'^version\s*=\s*"([^"]+)"', pyproject, re.MULTILINE
  )
  init_ver = re.search(
      r'else\s+"([^"]+)"\s*#\s*x-release-please-version', init_py
  )
  sbt_ver = re.search(
      r'version\s*:=\s*"([^"]+)",\s*//\s*x-release-please-version', build_sbt
  )

  assert pyproject_ver is not None
  assert init_ver is not None
  assert sbt_ver is not None
  expected = pyproject_ver.group(1)
  assert package_json["version"] == expected
  assert init_ver.group(1) == expected
  assert sbt_ver.group(1) == expected
  if managed_spark_cell_monitoring.__version__ != "unknown":
    assert managed_spark_cell_monitoring.__version__ == expected


def test_python_floor_matches_workflows():
  """Test that requires-python matches vermin.yaml and ci.yml."""
  repo_root = pathlib.Path(__file__).resolve().parent.parent
  pyproject = (repo_root / "pyproject.toml").read_text(encoding="utf-8")
  vermin_yml = (
      repo_root / ".github" / "workflows" / "vermin.yaml"
  ).read_text(encoding="utf-8")
  ci_yml = (
      repo_root / ".github" / "workflows" / "ci.yml"
  ).read_text(encoding="utf-8")

  req_match = re.search(
      r'^requires-python\s*=\s*">=(\d+\.\d+)"', pyproject, re.MULTILINE
  )
  vermin_match = re.search(r"--target=(\d+\.\d+)-", vermin_yml)
  ci_match = re.search(r'python-version:\s*\["(\d+\.\d+)"', ci_yml)

  assert req_match is not None
  assert vermin_match is not None
  assert ci_match is not None
  assert req_match.group(1) == vermin_match.group(1) == ci_match.group(1)


def test_operation_snapshots_monotonicity_and_terminal_protection():
  """Stale versions and non-terminal updates cannot overwrite newer/terminal state."""
  widget = ManagedSparkCellWidget(run_id="run-mono", session_id="sess-mono")
  widget.send = mock.MagicMock()

  widget.send_operation_telemetry({
      "operation_id": "op-1",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 5,
      "final_snapshot": False,
      "jobs": [{"job_id": 1, "status": "JOB_STATUS_RUNNING", "num_tasks": 4}],
  })
  # Lower version snapshot must be dropped without overwriting or sending.
  widget.send_operation_telemetry({
      "operation_id": "op-1",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 4,
      "final_snapshot": False,
      "jobs": [{"job_id": 1, "status": "JOB_STATUS_RUNNING", "num_tasks": 2}],
  })
  assert widget.operation_snapshots["op-1"]["version"] == 5
  assert widget.send.call_count == 1

  # Terminal snapshot (final_snapshot=True) at version 5.
  widget.send_operation_telemetry({
      "operation_id": "op-1",
      "operation_state": "OPERATION_STATE_SUCCEEDED",
      "version": 5,
      "final_snapshot": True,
      "jobs": [{"job_id": 1, "status": "JOB_STATUS_SUCCEEDED", "num_tasks": 4}],
  })
  assert widget.send.call_count == 2

  # Non-terminal update (even at higher version) must not overwrite terminal state.
  widget.send_operation_telemetry({
      "operation_id": "op-1",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 6,
      "final_snapshot": False,
      "jobs": [{"job_id": 1, "status": "JOB_STATUS_RUNNING", "num_tasks": 4}],
  })
  assert widget.operation_snapshots["op-1"]["operation_state"] == "OPERATION_STATE_SUCCEEDED"
  assert widget.operation_snapshots["op-1"]["final_snapshot"] is True
  assert widget.send.call_count == 2

  # Equal-version unchanged synthetic closeout preserves final_snapshot=True if already set.
  widget.send_operation_telemetry({
      "operation_id": "op-1",
      "operation_state": "OPERATION_STATE_TERMINATING",
      "execution_outcome": "SUCCEEDED",
      "version": 5,
      "unchanged": True,
      "final_snapshot": False,
  })
  assert widget.operation_snapshots["op-1"]["final_snapshot"] is True
  assert widget.operation_snapshots["op-1"]["execution_outcome"] == "SUCCEEDED"

  # Non-terminal same-version update after synthetic execution_outcome=SUCCEEDED is ignored.
  widget.send_operation_telemetry({
      "operation_id": "op-2",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 3,
      "jobs": [{"job_id": 2, "status": "JOB_STATUS_RUNNING", "num_tasks": 1}],
  })
  widget.send_operation_telemetry({
      "operation_id": "op-2",
      "operation_state": "OPERATION_STATE_TERMINATING",
      "execution_outcome": "SUCCEEDED",
      "version": 3,
      "unchanged": True,
      "final_snapshot": False,
  })
  widget.send.reset_mock()
  widget.send_operation_telemetry({
      "operation_id": "op-2",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 3,
      "jobs": [{"job_id": 2, "status": "JOB_STATUS_RUNNING", "num_tasks": 1}],
  })
  widget.send.assert_not_called()
  assert widget.operation_snapshots["op-2"]["execution_outcome"] == "SUCCEEDED"


def test_operation_snapshots_thread_safety():
  """Concurrent telemetry updates, widget_ready replays, and unmount clears stay thread-safe."""
  widget = ManagedSparkCellWidget(run_id="run-ts", session_id="sess-ts")
  widget.send = mock.MagicMock()
  errors = []
  stop = threading.Event()

  def _writer(worker_idx):
    try:
      for ver in range(1, 150):
        widget.send_operation_telemetry({
            "operation_id": f"op-{worker_idx}-{ver % 5}",
            "operation_state": "OPERATION_STATE_RUNNING",
            "version": ver,
            "jobs": [{"job_id": ver, "status": "JOB_STATUS_RUNNING", "num_tasks": 1}],
        })
    except BaseException as exc:
      errors.append(exc)

  def _reader():
    try:
      while not stop.is_set():
        widget._handle_frontend_message(widget, {"type": "widget_ready"})
    except BaseException as exc:
      errors.append(exc)

  def _cleaner():
    try:
      while not stop.is_set():
        widget.cleanup(clear_history=True)
    except BaseException as exc:
      errors.append(exc)

  threads = [threading.Thread(target=_writer, args=(i,)) for i in range(4)]
  reader = threading.Thread(target=_reader)
  cleaner = threading.Thread(target=_cleaner)
  reader.start()
  cleaner.start()
  for t in threads:
    t.start()
  for t in threads:
    t.join(timeout=5.0)
  stop.set()
  reader.join(timeout=5.0)
  cleaner.join(timeout=5.0)

  assert not errors
  widget.cleanup(clear_history=True)
  assert widget.operation_snapshots == {}


def test_operation_snapshot_unchanged_merge_preserves_and_updates_query():
  """Unchanged snapshot merges preserve existing query and update when provided."""
  widget = ManagedSparkCellWidget(run_id="run-q", session_id="sess-q")
  widget.send = mock.MagicMock()

  widget.send_operation_telemetry({
      "operation_id": "op-q1",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 1,
      "query": "SELECT * FROM t",
      "jobs": [{"job_id": 0, "status": "JOB_STATUS_RUNNING", "num_tasks": 2}],
  })
  assert widget.operation_snapshots["op-q1"]["query"] == "SELECT * FROM t"

  # Unchanged closeout without "query" preserves existing query.
  widget.send_operation_telemetry({
      "operation_id": "op-q1",
      "operation_state": "OPERATION_STATE_SUCCEEDED",
      "execution_outcome": "SUCCEEDED",
      "version": 1,
      "unchanged": True,
      "final_snapshot": False,
  })
  assert widget.operation_snapshots["op-q1"]["query"] == "SELECT * FROM t"
  assert widget.operation_snapshots["op-q1"]["execution_outcome"] == "SUCCEEDED"

  # Unchanged snapshot with a non-empty "query" updates it.
  widget.send_operation_telemetry({
      "operation_id": "op-q2",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 1,
      "jobs": [{"job_id": 1, "status": "JOB_STATUS_RUNNING", "num_tasks": 1}],
  })
  widget.send_operation_telemetry({
      "operation_id": "op-q2",
      "operation_state": "OPERATION_STATE_SUCCEEDED",
      "version": 1,
      "unchanged": True,
      "final_snapshot": True,
      "query": "SELECT count(*) FROM t",
  })
  assert widget.operation_snapshots["op-q2"]["query"] == "SELECT count(*) FROM t"

  # Newer full snapshot omitting "query" still carries forward the cached query for replay.
  widget.send_operation_telemetry({
      "operation_id": "op-q3",
      "operation_state": "OPERATION_STATE_RUNNING",
      "version": 1,
      "query": "SELECT id FROM items",
      "jobs": [{"job_id": 2, "status": "JOB_STATUS_RUNNING", "num_tasks": 2}],
  })
  widget.send_operation_telemetry({
      "operation_id": "op-q3",
      "operation_state": "OPERATION_STATE_SUCCEEDED",
      "version": 2,
      "final_snapshot": True,
      "jobs": [{"job_id": 2, "status": "JOB_STATUS_SUCCEEDED", "num_tasks": 2}],
  })
  assert widget.operation_snapshots["op-q3"]["query"] == "SELECT id FROM items"
