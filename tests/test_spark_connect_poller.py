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
"""Unit tests for Spark Connect GetStatus `CellMonitorPoller`."""

import contextvars
import threading
from unittest import mock

import grpc
from managed_spark_cell_monitoring._third_party.apache_spark import (
    GRPC_GET_STATUS_METHOD,
    cell_monitor_pb2,
    spark_connect_status_pb2,
)

from managed_spark_cell_monitoring import _spark_connect_poller, spark_connect


class _FakeRpcError(grpc.RpcError):
    def __init__(self, status_code: grpc.StatusCode, details: str = ""):
        super().__init__(details)
        self._code = status_code
        self._details = details

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return self._details


class _FakeController:
    def __init__(self, active_cell_id: str | None = "cell-1"):
        self.active_cell_id = active_cell_id
        self.enabled = True
        self.registered: list[tuple[str, str, str]] = []
        self.updates: list[tuple[str, dict, str]] = []
        self.completed: list[tuple[str, str, dict | None, str]] = []
        self.update_event = threading.Event()

    def is_enabled(self) -> bool:
        return self.enabled

    def current_cell_id(self) -> str | None:
        if not self.enabled:
            return None
        return self.active_cell_id

    def register_operation(self, cell_id: str, operation_id: str, spark_ui_url: str = "") -> bool:
        if not self.enabled:
            return False
        self.registered.append((cell_id, operation_id, spark_ui_url))
        return True

    def update_operation(self, cell_id: str, snapshot: dict, spark_ui_url: str = "") -> bool:
        self.updates.append((cell_id, snapshot, spark_ui_url))
        self.update_event.set()
        return True

    def complete_operation(
        self,
        cell_id: str,
        operation_id: str,
        final_snapshot: dict | None = None,
        spark_ui_url: str = "",
    ) -> None:
        self.completed.append((cell_id, operation_id, final_snapshot, spark_ui_url))


def _pack_telemetry(
    version: int = 1,
    unchanged: bool = False,
    final_snapshot: bool = False,
    jobs: list[cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry] | None = None,
    running_tasks: cell_monitor_pb2.CellMonitorTelemetry.RunningTasks | None = None,
):
    msg = cell_monitor_pb2.CellMonitorTelemetry(
        version=version,
        unchanged=unchanged,
        final_snapshot=final_snapshot,
        jobs=jobs or [],
    )
    if running_tasks is not None:
        msg.running_tasks.CopyFrom(running_tasks)
    packed = spark_connect_status_pb2.GetStatusResponse.OperationStatus().extensions.add()
    packed.Pack(msg)
    return packed


def _make_fake_client(rpc_handler):
    client = mock.MagicMock()
    client._closed = False
    client._session_id = "sess-uuid-1"
    client._server_session_id = "srv-sess-1"
    client._user_id = "alice"
    client._builder.userAgent = "managed-spark-test"
    client._builder.metadata.return_value = [("x-goog-user-project", "p1")]

    def _unary_unary(method, request_serializer=None, response_deserializer=None):
        assert method == GRPC_GET_STATUS_METHOD

        def _invoke(req, timeout=None, metadata=None):
            raw_req = request_serializer(req)
            parsed_req = spark_connect_status_pb2.GetStatusRequest.FromString(raw_req)
            resp = rpc_handler(parsed_req, timeout=timeout, metadata=metadata)
            return response_deserializer(resp.SerializeToString())

        return _invoke

    client._channel.unary_unary.side_effect = _unary_unary
    return client


def _unpack_req_telemetry(
    req: spark_connect_status_pb2.GetStatusRequest,
) -> cell_monitor_pb2.CellMonitorTelemetryRequest:
    out = cell_monitor_pb2.CellMonitorTelemetryRequest()
    for ext in req.operation_status.extensions:
        if ext.Is(cell_monitor_pb2.CellMonitorTelemetryRequest.DESCRIPTOR):
            ext.Unpack(out)
            break
    return out


def test_active_polling_since_versions_wait_for_final_and_telemetry_fields():
    requests_seen: list[spark_connect_status_pb2.GetStatusRequest] = []
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    def _handler(req, timeout=None, metadata=None):
        requests_seen.append(req)
        tel_req = _unpack_req_telemetry(req)
        resp = spark_connect_status_pb2.GetStatusResponse(
            session_id=req.session_id,
            server_side_session_id="srv-sess-1",
        )
        for op_id in req.operation_status.operation_ids:
            since = tel_req.since_versions.get(op_id, 0)
            if since == 0 and not tel_req.wait_for_final:
                ext = _pack_telemetry(
                    version=2,
                    jobs=[
                        cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                            job_id=10,
                            status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_RUNNING,
                            submission_time_ms=1000,
                            num_tasks=4,
                            num_completed_tasks=2,
                            num_active_tasks=2,
                            num_failed_tasks=0,
                        )
                    ],
                    running_tasks=cell_monitor_pb2.CellMonitorTelemetry.RunningTasks(
                        slot_width_ms=250,
                        start_time_ms=1000,
                        values=[2],
                    ),
                )
                resp.operation_statuses.append(
                    spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                        operation_id=op_id,
                        state=op_state_enum.OPERATION_STATE_RUNNING,
                        extensions=[ext],
                    )
                )
            elif tel_req.wait_for_final:
                ext = _pack_telemetry(
                    version=3,
                    final_snapshot=True,
                    jobs=[
                        cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                            job_id=10,
                            status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_SUCCEEDED,
                            submission_time_ms=1000,
                            completion_time_ms=1400,
                            num_tasks=4,
                            num_completed_tasks=4,
                            num_active_tasks=0,
                            num_failed_tasks=0,
                        )
                    ],
                )
                resp.operation_statuses.append(
                    spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                        operation_id=op_id,
                        state=op_state_enum.OPERATION_STATE_TERMINATING,
                        extensions=[ext],
                    )
                )
            else:
                ext = _pack_telemetry(version=2, unchanged=True)
                resp.operation_statuses.append(
                    spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                        operation_id=op_id,
                        state=op_state_enum.OPERATION_STATE_RUNNING,
                        extensions=[ext],
                    )
                )
        return resp

    ctrl = _FakeController(active_cell_id="cell-abc")
    client = _make_fake_client(_handler)
    poller = spark_connect.create_session_poller(
        client,
        spark_ui_url_getter=lambda: "https://console.cloud.google.com/dataproc/s1",
        controller=ctrl,
        poll_interval_s=0.05,
    )
    try:
        assert poller.begin_operation("op-1")
        assert poller.should_suppress_progress_bar("op-1")
        assert ctrl.update_event.wait(timeout=2.0)

        poller.finish_operation("op-1", outcome="SUCCEEDED")
        assert not poller.should_suppress_progress_bar("op-1")

        assert len(ctrl.updates) == 2
        first_snap = ctrl.updates[0][1]
        assert first_snap["version"] == 2
        assert first_snap["operation_state"] == "OPERATION_STATE_RUNNING"
        assert first_snap["jobs"][0]["status"] == "JOB_STATUS_RUNNING"
        assert first_snap["jobs"][0]["num_tasks"] == 4
        assert first_snap["jobs"][0]["submission_time_ms"] == 1000
        assert "name" not in first_snap["jobs"][0]
        assert first_snap["running_tasks"] == {
            "slot_width_ms": 250,
            "start_time_ms": 1000,
            "values": [2],
        }

        last_snap = ctrl.updates[-1][1]
        assert last_snap["version"] == 3
        assert last_snap["final_snapshot"] is True
        assert last_snap["operation_state"] == "OPERATION_STATE_TERMINATING"
        assert last_snap["execution_outcome"] == "SUCCEEDED"
        assert len(ctrl.completed) == 1
        assert ctrl.completed[0][1] == "op-1"

        first_tel_req = _unpack_req_telemetry(requests_seen[0])
        assert first_tel_req.wait_for_final is False
        final_tel_req = _unpack_req_telemetry(requests_seen[-1])
        assert final_tel_req.wait_for_final is True
        assert final_tel_req.since_versions["op-1"] == 2
    finally:
        poller.close()


def test_unchanged_and_rpc_error_on_final_poll_push_terminal_outcome():
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus
    fail_final_rpc = False

    def _handler(req, timeout=None, metadata=None):
        tel_req = _unpack_req_telemetry(req)
        if tel_req.wait_for_final and fail_final_rpc:
            raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "transient")
        resp = spark_connect_status_pb2.GetStatusResponse()
        for op_id in req.operation_status.operation_ids:
            since = tel_req.since_versions.get(op_id, 0)
            if since == 0:
                ext = _pack_telemetry(
                    version=4,
                    final_snapshot=False,
                    jobs=[
                        cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                            job_id=1,
                            status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_RUNNING,
                            num_tasks=8,
                            num_active_tasks=8,
                        )
                    ],
                )
            else:
                # Server state still RUNNING and unchanged=True after wait_for_final timeout
                ext = _pack_telemetry(version=4, unchanged=True, final_snapshot=False)
            resp.operation_statuses.append(
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_RUNNING,
                    extensions=[ext],
                )
            )
        return resp

    ctrl = _FakeController()
    client = _make_fake_client(_handler)
    poller = _spark_connect_poller.CellMonitorPoller(client, controller=ctrl, poll_interval_s=0.05)
    try:
        # Case 1: unchanged=True + state=RUNNING on final poll -> CANCELLED outcome
        assert poller.begin_operation("op-unchanged")
        assert ctrl.update_event.wait(timeout=2.0)
        poller.finish_operation("op-unchanged", outcome="CANCELLED")

        final_u = [u[1] for u in ctrl.updates if u[1]["operation_id"] == "op-unchanged"][-1]
        assert final_u["unchanged"] is True
        assert final_u["final_snapshot"] is False
        assert final_u["execution_outcome"] == "CANCELLED"

        # Case 2: final poll RPC transiently fails -> synthetic terminal closeout still pushed!
        ctrl.update_event.clear()
        fail_final_rpc = True
        assert poller.begin_operation("op-rpc-fail")
        assert ctrl.update_event.wait(timeout=2.0)
        poller.finish_operation("op-rpc-fail", outcome="FAILED")

        final_f = [u[1] for u in ctrl.updates if u[1]["operation_id"] == "op-rpc-fail"][-1]
        assert final_f["unchanged"] is True
        assert final_f["final_snapshot"] is False
        assert final_f["execution_outcome"] == "FAILED"
    finally:
        poller.close()


def test_multi_operation_request_uses_per_operation_since_versions_map():
    ctrl = _FakeController()
    client = _make_fake_client(lambda req, **kw: spark_connect_status_pb2.GetStatusResponse())
    poller = _spark_connect_poller.CellMonitorPoller(client, controller=ctrl, poll_interval_s=10.0)
    try:
        op_a = _spark_connect_poller._TrackedOperation(
            operation_id="op-a", cell_id="cell-1", last_version=5
        )
        op_b = _spark_connect_poller._TrackedOperation(
            operation_id="op-b", cell_id="cell-1", last_version=0
        )
        req = poller._build_request([op_a, op_b], wait_for_final=False)
        tel_req = _unpack_req_telemetry(req)
        assert dict(tel_req.since_versions) == {"op-a": 5}
        assert tel_req.wait_for_final is False
    finally:
        poller.close()


def test_unimplemented_and_disabled_plugin_fallback():
    ctx_tag = contextvars.ContextVar("cell_ctx_tag", default="wrong")
    fallback_seen: list[tuple[list[str], str]] = []
    done_fallback = threading.Event()

    def _unimplemented_handler(req, timeout=None, metadata=None):
        raise _FakeRpcError(grpc.StatusCode.UNIMPLEMENTED, "Method GetStatus not found")

    def _on_fallback(op_ids: list[str]):
        fallback_seen.append((op_ids, ctx_tag.get()))
        done_fallback.set()

    ctrl = _FakeController()
    poller = _spark_connect_poller.CellMonitorPoller(
        _make_fake_client(_unimplemented_handler),
        on_fallback=_on_fallback,
        controller=ctrl,
        poll_interval_s=0.02,
    )
    try:
        tok = ctx_tag.set("cell-42-ctx")
        try:
            assert poller.begin_operation("op-r30")
        finally:
            ctx_tag.reset(tok)

        assert done_fallback.wait(timeout=2.0)
        assert not poller.is_supported
        assert not poller.should_suppress_progress_bar("op-r30")
        assert fallback_seen == [(["op-r30"], "cell-42-ctx")]
        poller.finish_operation("op-r30")
        assert not poller.begin_operation("op-next")
    finally:
        poller.close()

    # Disabled server plugin even when GetStatus returns OPERATION_STATE_RUNNING on finish
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    def _plugin_off_handler(req, timeout=None, metadata=None):
        resp = spark_connect_status_pb2.GetStatusResponse()
        for op_id in req.operation_status.operation_ids:
            resp.operation_statuses.append(
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_RUNNING,
                    extensions=[],
                )
            )
        return resp

    fallback_ops: list[str] = []
    poller2 = _spark_connect_poller.CellMonitorPoller(
        _make_fake_client(_plugin_off_handler),
        on_fallback=fallback_ops.extend,
        controller=ctrl,
        poll_interval_s=5.0,
    )
    try:
        assert poller2.begin_operation("op-plugin-off")
        poller2.note_spark_tasks_seen("op-plugin-off")
        poller2.finish_operation("op-plugin-off")
        assert not poller2.is_supported
        assert fallback_ops == ["op-plugin-off"]
    finally:
        poller2.close()


def test_get_rpc_callable_initializes_once_under_concurrency():
    unary_calls = 0
    unary_lock = threading.Lock()
    entered = threading.Event()
    proceed = threading.Event()
    sentinel_rpc = object()

    client = _make_fake_client(lambda req, timeout=None, metadata=None: None)

    def _slow_unary_unary(method, request_serializer=None, response_deserializer=None):
        nonlocal unary_calls
        assert method == GRPC_GET_STATUS_METHOD
        with unary_lock:
            unary_calls += 1
        entered.set()
        proceed.wait(timeout=2.0)
        return sentinel_rpc

    client._channel.unary_unary.side_effect = _slow_unary_unary
    poller = spark_connect.create_session_poller(
        client,
        controller=_FakeController(),
        poll_interval_s=0.05,
    )
    results: list[object | None] = []
    barrier = threading.Barrier(4)

    def _worker():
        barrier.wait(timeout=2.0)
        results.append(poller._get_rpc_callable())

    try:
        threads = [threading.Thread(target=_worker) for _ in range(4)]
        for t in threads:
            t.start()
        assert entered.wait(timeout=2.0)
        proceed.set()
        for t in threads:
            t.join(timeout=2.0)

        assert unary_calls == 1
        assert results == [sentinel_rpc] * 4
    finally:
        poller.close()


def test_terminal_state_without_final_snapshot_still_waits_for_final():
    requests_seen: list[bool] = []
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    def _handler(req, timeout=None, metadata=None):
        tel_req = _unpack_req_telemetry(req)
        requests_seen.append(bool(tel_req.wait_for_final))
        resp = spark_connect_status_pb2.GetStatusResponse(
            session_id=req.session_id,
            server_side_session_id="srv-sess-1",
        )
        for op_id in req.operation_status.operation_ids:
            if not tel_req.wait_for_final:
                ext = _pack_telemetry(
                    version=2,
                    final_snapshot=False,
                    jobs=[
                        cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                            job_id=5,
                            status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_RUNNING,
                            num_tasks=4,
                            num_active_tasks=2,
                        )
                    ],
                )
            else:
                ext = _pack_telemetry(
                    version=3,
                    final_snapshot=True,
                    jobs=[
                        cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                            job_id=5,
                            status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_SUCCEEDED,
                            num_tasks=4,
                            num_completed_tasks=4,
                        )
                    ],
                )
            resp.operation_statuses.append(
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_SUCCEEDED,
                    extensions=[ext],
                )
            )
        return resp

    ctrl = _FakeController(active_cell_id="cell-term")
    poller = spark_connect.create_session_poller(
        _make_fake_client(_handler),
        controller=ctrl,
        poll_interval_s=0.05,
    )
    try:
        assert poller.begin_operation("op-term")
        assert ctrl.update_event.wait(timeout=2.0)

        poller.finish_operation("op-term", outcome="SUCCEEDED")

        assert False in requests_seen
        assert True in requests_seen
        assert ctrl.updates[-1][1]["version"] == 3
        assert ctrl.updates[-1][1]["final_snapshot"] is True
        assert ctrl.completed == [("cell-term", "op-term", None, "")]
    finally:
        poller.close()


def test_final_snapshot_on_poll_skips_redundant_wait_for_final():
    wait_for_final_flags: list[bool] = []
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    def _handler(req, timeout=None, metadata=None):
        tel_req = _unpack_req_telemetry(req)
        wait_for_final_flags.append(bool(tel_req.wait_for_final))
        ext = _pack_telemetry(
            version=4,
            final_snapshot=True,
            jobs=[
                cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                    job_id=9,
                    status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_SUCCEEDED,
                    num_tasks=2,
                    num_completed_tasks=2,
                )
            ],
        )
        return spark_connect_status_pb2.GetStatusResponse(
            session_id=req.session_id,
            server_side_session_id="srv-sess-1",
            operation_statuses=[
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_SUCCEEDED,
                    extensions=[ext],
                )
                for op_id in req.operation_status.operation_ids
            ],
        )

    ctrl = _FakeController(active_cell_id="cell-final")
    poller = spark_connect.create_session_poller(
        _make_fake_client(_handler),
        controller=ctrl,
        poll_interval_s=0.05,
    )
    try:
        assert poller.begin_operation("op-final")
        assert ctrl.update_event.wait(timeout=2.0)

        poller.finish_operation("op-final", outcome="SUCCEEDED")

        assert wait_for_final_flags
        assert True not in wait_for_final_flags
        assert len(ctrl.updates) == 1
        assert ctrl.updates[0][1]["version"] == 4
        assert ctrl.completed == [("cell-final", "op-final", None, "")]
    finally:
        poller.close()


def test_fast_query_retries_transient_final_rpc_when_no_telemetry_seen():
    final_attempts = 0
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    def _handler(req, timeout=None, metadata=None):
        nonlocal final_attempts
        tel_req = _unpack_req_telemetry(req)
        if not tel_req.wait_for_final:
            raise _FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED, "transient poll")
        final_attempts += 1
        if final_attempts == 1:
            raise _FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED, "transient timeout")
        ext = _pack_telemetry(
            version=1,
            final_snapshot=True,
            jobs=[
                cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                    job_id=7,
                    status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_SUCCEEDED,
                    num_tasks=2,
                    num_completed_tasks=2,
                )
            ],
        )
        return spark_connect_status_pb2.GetStatusResponse(
            session_id=req.session_id,
            server_side_session_id="srv-sess-1",
            operation_statuses=[
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_SUCCEEDED,
                    extensions=[ext],
                )
                for op_id in req.operation_status.operation_ids
            ],
        )

    fallback_ops: list[str] = []
    ctrl = _FakeController(active_cell_id="cell-fast")
    poller = _spark_connect_poller.CellMonitorPoller(
        _make_fake_client(_handler),
        on_fallback=fallback_ops.extend,
        controller=ctrl,
        poll_interval_s=10.0,
    )
    try:
        assert poller.begin_operation("op-fast")
        poller.finish_operation("op-fast", outcome="SUCCEEDED")

        assert final_attempts == 2
        assert fallback_ops == []
        assert len(ctrl.updates) == 1
        assert ctrl.updates[0][1]["operation_id"] == "op-fast"
        assert ctrl.updates[0][1]["final_snapshot"] is True
        assert ctrl.completed == [("cell-fast", "op-fast", None, "")]
    finally:
        poller.close()


def test_fast_query_falls_back_to_op_link_after_double_transient_final_rpc_error():
    ctx_tag = contextvars.ContextVar("fast_fallback_ctx", default="wrong")
    final_attempts = 0
    fallback_seen: list[tuple[list[str], str]] = []

    def _handler(req, timeout=None, metadata=None):
        nonlocal final_attempts
        tel_req = _unpack_req_telemetry(req)
        if tel_req.wait_for_final:
            final_attempts += 1
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "still transient")

    ctrl = _FakeController(active_cell_id="cell-fast-err")
    poller = _spark_connect_poller.CellMonitorPoller(
        _make_fake_client(_handler),
        on_fallback=lambda op_ids: fallback_seen.append((op_ids, ctx_tag.get())),
        controller=ctrl,
        poll_interval_s=10.0,
    )
    try:
        tok = ctx_tag.set("cell-fast-ctx")
        try:
            assert poller.begin_operation("op-fast-err")
        finally:
            ctx_tag.reset(tok)
        poller.finish_operation("op-fast-err", outcome="SUCCEEDED")

        assert final_attempts == 2
        assert poller.is_supported
        assert fallback_seen == [(["op-fast-err"], "cell-fast-ctx")]
        assert ctrl.updates == []
        assert ctrl.completed == [("cell-fast-err", "op-fast-err", None, "")]
    finally:
        poller.close()


def test_begin_operation_attaches_query_to_snapshots_and_synthetic_closeout():
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus
    fail_final_rpc = False

    def _handler(req, timeout=None, metadata=None):
        tel_req = _unpack_req_telemetry(req)
        if tel_req.wait_for_final and fail_final_rpc:
            raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "transient final")
        resp = spark_connect_status_pb2.GetStatusResponse()
        for op_id in req.operation_status.operation_ids:
            ext = _pack_telemetry(
                version=1,
                final_snapshot=False,
                jobs=[
                    cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                        job_id=0,
                        status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_RUNNING,
                        num_tasks=4,
                        num_active_tasks=2,
                    ),
                    cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                        job_id=1,
                        status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_RUNNING,
                        num_tasks=6,
                        num_active_tasks=3,
                    ),
                ],
            )
            resp.operation_statuses.append(
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_RUNNING,
                    extensions=[ext],
                )
            )
        return resp

    ctrl = _FakeController(active_cell_id="cell-query")
    poller = _spark_connect_poller.CellMonitorPoller(
        _make_fake_client(_handler),
        controller=ctrl,
        poll_interval_s=0.05,
    )
    try:
        fail_final_rpc = True
        assert poller.begin_operation("op-sql", query="  SELECT *\nFROM orders  ")
        assert ctrl.update_event.wait(timeout=2.0)
        poller.finish_operation("op-sql", outcome="SUCCEEDED")

        op_sql_updates = [u[1] for u in ctrl.updates if u[1]["operation_id"] == "op-sql"]
        assert len(op_sql_updates) == 2
        assert op_sql_updates[0]["query"] == "SELECT *\nFROM orders"
        assert len(op_sql_updates[0]["jobs"]) == 2
        # Synthetic closeout also preserves query.
        assert op_sql_updates[1]["unchanged"] is True
        assert op_sql_updates[1]["query"] == "SELECT *\nFROM orders"

        # Backward compat: omitting query or passing whitespace-only omits "query" key.
        ctrl.update_event.clear()
        fail_final_rpc = False
        assert poller.begin_operation("op-no-query", query="   ")
        assert ctrl.update_event.wait(timeout=2.0)
        poller.finish_operation("op-no-query", outcome="SUCCEEDED")

        no_query_updates = [u[1] for u in ctrl.updates if u[1]["operation_id"] == "op-no-query"]
        assert no_query_updates
        assert all("query" not in snap for snap in no_query_updates)
    finally:
        poller.close()


def test_telemetry_to_snapshot_forward_compat_job_query_and_description():
    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    class _FakeJobProto:
        job_id = 3
        status = cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_RUNNING
        num_tasks = 2
        num_completed_tasks = 1
        num_active_tasks = 1
        num_failed_tasks = 0
        query = "  SELECT 1  "
        description = "  desc from server  "

        @staticmethod
        def HasField(_name: str) -> bool:
            return False

    class _FakeTelemetry:
        version = 1
        unchanged = False
        final_snapshot = False
        jobs = [_FakeJobProto()]

        @staticmethod
        def HasField(_name: str) -> bool:
            return False

    snap = _spark_connect_poller._telemetry_to_snapshot(
        "op-fwd",
        op_state_enum.OPERATION_STATE_RUNNING,
        _FakeTelemetry(),
        query="  SELECT 2  ",
    )
    assert snap["query"] == "SELECT 2"
    assert snap["jobs"][0]["query"] == "SELECT 1"
    assert snap["jobs"][0]["description"] == "desc from server"


def test_begin_operation_extracts_query_from_request():
    import types

    op_state_enum = spark_connect_status_pb2.GetStatusResponse.OperationStatus

    def _handler(req, timeout=None, metadata=None):
        resp = spark_connect_status_pb2.GetStatusResponse()
        for op_id in req.operation_status.operation_ids:
            ext = _pack_telemetry(
                version=1,
                final_snapshot=True,
                jobs=[
                    cell_monitor_pb2.CellMonitorTelemetry.JobTelemetry(
                        job_id=0,
                        status=cell_monitor_pb2.CellMonitorTelemetry.JOB_STATUS_SUCCEEDED,
                        num_tasks=2,
                        num_completed_tasks=2,
                    ),
                ],
            )
            resp.operation_statuses.append(
                spark_connect_status_pb2.GetStatusResponse.OperationStatus(
                    operation_id=op_id,
                    state=op_state_enum.OPERATION_STATE_SUCCEEDED,
                    extensions=[ext],
                )
            )
        return resp

    sql_rel = types.SimpleNamespace(
        WhichOneof=lambda name: "sql" if name == "rel_type" else None,
        sql=types.SimpleNamespace(query="  SELECT id FROM orders  "),
    )
    fake_req = types.SimpleNamespace(
        plan=types.SimpleNamespace(
            WhichOneof=lambda name: "root" if name == "op_type" else None,
            root=sql_rel,
        )
    )

    ctrl = _FakeController(active_cell_id="cell-req")
    poller = _spark_connect_poller.CellMonitorPoller(
        _make_fake_client(_handler),
        controller=ctrl,
        poll_interval_s=0.05,
    )
    try:
        # 1. Extracts query automatically from `request=` when `query=` is omitted.
        assert poller.begin_operation("op-from-req", request=fake_req)
        assert ctrl.update_event.wait(timeout=2.0)
        poller.finish_operation("op-from-req", outcome="SUCCEEDED")

        req_updates = [u[1] for u in ctrl.updates if u[1]["operation_id"] == "op-from-req"]
        assert req_updates
        assert req_updates[0]["query"] == "SELECT id FROM orders"

        # 2. Explicit `query=` takes precedence over `request=`.
        ctrl.update_event.clear()
        assert poller.begin_operation(
            "op-explicit", request=fake_req, query="  CUSTOM QUERY  "
        )
        assert ctrl.update_event.wait(timeout=2.0)
        poller.finish_operation("op-explicit", outcome="SUCCEEDED")

        exp_updates = [u[1] for u in ctrl.updates if u[1]["operation_id"] == "op-explicit"]
        assert exp_updates
        assert exp_updates[0]["query"] == "CUSTOM QUERY"
    finally:
        poller.close()
