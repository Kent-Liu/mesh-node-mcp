from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client

from mesh_node_mcp.config import ConfigError, SafetyConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.mcp.tools import ALL_SPECS, validate_disabled_tools
from mesh_node_mcp.safety.confirmation import ConfirmationStore
from mesh_node_mcp.safety.diff import FieldChange, compute_changes
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.operations import OperationPlan, OperationRunner, OperationStatus
from mesh_node_mcp.storage.database import IN_MEMORY, Database
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import StaticStatusSource, connected_status, make_services


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


# --- confirmation codes ---------------------------------------------------------

BINDING: dict[str, Any] = {
    "principal": "desktop",
    "action": "device_reboot",
    "gateway": "gw",
    "parameters": {"delay_seconds": 5},
}


def test_confirmation_code_works_once() -> None:
    store = ConfirmationStore(120)
    challenge = store.issue(**BINDING)
    assert len(challenge.code) == 8 and challenge.expires_in_seconds == 120
    store.consume(challenge.code.upper(), **BINDING)
    with pytest.raises(ToolFailure) as info:
        store.consume(challenge.code, **BINDING)
    assert info.value.code == "confirmation_invalid"


@pytest.mark.parametrize(
    "changed",
    [
        {"principal": "laptop"},
        {"action": "device_factory_reset"},
        {"gateway": "other"},
        {"parameters": {"delay_seconds": 6}},
    ],
)
def test_confirmation_code_is_bound_and_spent_on_mismatch(changed: dict[str, Any]) -> None:
    store = ConfirmationStore(120)
    code = store.issue(**BINDING).code
    with pytest.raises(ToolFailure) as info:
        store.consume(code, **{**BINDING, **changed})
    assert info.value.code == "confirmation_mismatch"
    with pytest.raises(ToolFailure) as info:
        store.consume(code, **BINDING)
    assert info.value.code == "confirmation_invalid"


def test_confirmation_code_expires() -> None:
    clock = Clock()
    store = ConfirmationStore(120, clock=clock)
    code = store.issue(**BINDING).code
    clock.now = 121
    with pytest.raises(ToolFailure) as info:
        store.consume(code, **BINDING)
    assert info.value.code == "confirmation_expired"


def test_parameter_order_does_not_matter() -> None:
    store = ConfirmationStore(120)
    code = store.issue(**{**BINDING, "parameters": {"a": 1, "b": 2}}).code
    store.consume(code, **{**BINDING, "parameters": {"b": 2, "a": 1}})


# --- diffs ----------------------------------------------------------------------


def test_compute_changes_only_reports_requested_differences() -> None:
    current = {"lora": {"region": "TW", "hop_limit": 3, "tx_power": 14}, "owner": "A"}
    requested = {"lora": {"region": "TW", "hop_limit": 5}, "owner": "B", "new_field": True}
    assert compute_changes(current, requested) == [
        FieldChange(path="lora.hop_limit", current=3, new=5),
        FieldChange(path="owner", current="A", new="B"),
        FieldChange(path="new_field", current=None, new=True),
    ]
    assert compute_changes(current, {"lora": {"region": "TW"}}) == []


# --- operation runner -----------------------------------------------------------


class Runner:
    def __init__(self, *, read_only: bool = False, clock: Clock | None = None) -> None:
        reasons = [ReadOnlyReason.GATEWAY_CONFIG] if read_only else None
        self.database = Database(IN_MEMORY)
        self.database.open()
        self.runner = OperationRunner(
            StaticStatusSource([connected_status("gw", read_only_reasons=reasons)]),
            ConfirmationStore(120, clock=clock or Clock()),
            AuditLog(self.database),
        )
        self.applied: list[OperationPlan] = []

    def run(self, risk: Risk, plan: OperationPlan, **kwargs: Any) -> Any:
        async def planner() -> OperationPlan:
            return plan

        async def applier(planned: OperationPlan) -> dict[str, Any]:
            self.applied.append(planned)
            return {"ok": True}

        options: dict[str, Any] = {
            "action": "test_action",
            "risk": risk,
            "gateway": "gw",
            "parameters": {"value": 1},
            "principal": "desktop",
            "confirmation_code": None,
            "plan": planner,
            "apply": applier,
        }
        options.update(kwargs)

        async def scenario() -> Any:
            return await self.runner.run(**options)

        return anyio.run(scenario)

    def audit(self) -> list[dict[str, Any]]:
        return self.database.run_sync(recent_audit)


CHANGE = OperationPlan(
    summary="set hop limit", changes=[FieldChange(path="lora.hop_limit", current=3, new=5)]
)


def test_write_applies_immediately_and_is_audited() -> None:
    r = Runner()
    result = r.run(Risk.WRITE, CHANGE)
    assert result.status is OperationStatus.APPLIED
    assert result.changes == CHANGE.changes and result.detail == {"ok": True}
    assert len(r.applied) == 1
    assert r.audit()[0]["outcome"] == "success"


def test_no_change_skips_apply_and_confirmation() -> None:
    r = Runner()
    result = r.run(Risk.DANGEROUS, OperationPlan(summary="already set"))
    assert result.status is OperationStatus.NO_CHANGE
    assert result.confirmation_code is None
    assert r.applied == [] and r.audit() == []


def test_dangerous_requires_preview_then_code() -> None:
    r = Runner()
    preview = r.run(Risk.DANGEROUS, CHANGE)
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert preview.changes == CHANGE.changes
    assert preview.confirmation_code and preview.next_step
    assert r.applied == [] and r.audit() == []

    applied = r.run(Risk.DANGEROUS, CHANGE, confirmation_code=preview.confirmation_code)
    assert applied.status is OperationStatus.APPLIED
    assert len(r.applied) == 1

    with pytest.raises(ToolFailure) as info:
        r.run(Risk.DANGEROUS, CHANGE, confirmation_code=preview.confirmation_code)
    assert info.value.code == "confirmation_invalid"
    assert [e["outcome"] for e in r.audit()] == ["rejected", "success"]


def test_actions_without_field_changes_still_need_confirmation() -> None:
    r = Runner()
    preview = r.run(Risk.DANGEROUS, OperationPlan(summary="reboot", is_action=True))
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED


def test_confirmation_for_other_arguments_is_rejected() -> None:
    r = Runner()
    code = r.run(Risk.DANGEROUS, CHANGE).confirmation_code
    with pytest.raises(ToolFailure) as info:
        r.run(Risk.DANGEROUS, CHANGE, confirmation_code=code, parameters={"value": 2})
    assert info.value.code == "confirmation_mismatch"
    assert r.applied == []


def test_read_only_gateway_is_refused_before_planning() -> None:
    r = Runner(read_only=True)
    with pytest.raises(ToolFailure) as info:
        r.run(Risk.WRITE, CHANGE)
    assert info.value.code == "read_only"
    assert r.audit()[0]["outcome"] == "rejected"


def test_unexpected_apply_error_is_audited_as_failure() -> None:
    r = Runner()

    async def broken(planned: OperationPlan) -> dict[str, Any]:
        raise RuntimeError("radio went away")

    with pytest.raises(RuntimeError):
        r.run(Risk.WRITE, CHANGE, apply=broken)
    entry = r.audit()[0]
    assert entry["outcome"] == "failure" and "radio went away" in entry["detail"]


def test_runner_rejects_read_risk() -> None:
    with pytest.raises(ValueError):
        Runner().run(Risk.READ, CHANGE)


# --- tool registration policy ---------------------------------------------------


def listed_tools(safety: SafetyConfig) -> list[Any]:
    server = create_mcp_server(make_services(), safety)

    async def scenario() -> list[Any]:
        async with Client(server) as client:
            return (await client.list_tools()).tools

    return anyio.run(scenario)


def test_every_tool_declares_a_matching_risk_and_annotations() -> None:
    tools = {t.name: t for t in listed_tools(SafetyConfig(expose_channel_keys=True))}
    assert set(tools) == {spec.name for spec in ALL_SPECS}
    for spec in ALL_SPECS:
        annotations = tools[spec.name].annotations
        assert annotations is not None
        assert annotations.read_only_hint is (spec.risk is Risk.READ)
        assert annotations.destructive_hint is (
            True if spec.risk is Risk.DANGEROUS else None if spec.risk is Risk.READ else False
        )


def test_disabled_tools_are_not_listed() -> None:
    names = [t.name for t in listed_tools(SafetyConfig(disabled_tools=["message_send"]))]
    assert "message_send" not in names and "message_list" in names


def test_read_only_service_lists_only_read_tools() -> None:
    tools = listed_tools(SafetyConfig(read_only=True))
    read_names = {
        spec.name for spec in ALL_SPECS if spec.risk is Risk.READ and not spec.exposes_channel_keys
    }
    assert {t.name for t in tools} == read_names


def test_channel_url_export_needs_operator_opt_in() -> None:
    assert "channel_url_export" not in [t.name for t in listed_tools(SafetyConfig())]
    enabled = [t.name for t in listed_tools(SafetyConfig(expose_channel_keys=True))]
    assert "channel_url_export" in enabled


def test_unknown_disabled_tool_is_a_config_error() -> None:
    with pytest.raises(ConfigError, match="message_sned"):
        validate_disabled_tools(SafetyConfig(disabled_tools=["message_sned"]))


def test_check_config_reports_unknown_disabled_tool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from mesh_node_mcp.__main__ import main

    monkeypatch.setenv("T", "secret")
    path = tmp_path / "config.yaml"
    path.write_text(
        "auth: {tokens: [{name: t, value_env: T}]}\nsafety: {disabled_tools: [reboot_all]}\n",
        encoding="utf-8",
    )
    assert main(["check-config", "--config", str(path)]) == 2
    assert "reboot_all" in capsys.readouterr().err


def test_planned_risk_lowers_declared_risk() -> None:
    r = Runner()
    plan = OperationPlan(summary="hop limit", changes=CHANGE.changes, risk=Risk.WRITE)
    result = r.run(Risk.DANGEROUS, plan)
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE


def test_planned_risk_cannot_exceed_declared_risk() -> None:
    r = Runner()
    plan = OperationPlan(summary="region", changes=CHANGE.changes, risk=Risk.DANGEROUS)
    with pytest.raises(ValueError):
        r.run(Risk.WRITE, plan)
    assert r.applied == []


def test_audit_parameters_replace_bound_parameters() -> None:
    r = Runner()
    r.run(Risk.WRITE, CHANGE, parameters={"psk": "secret"}, audit_parameters={"psk": "<redacted>"})
    assert "secret" not in str(r.audit()[0])


def test_service_operations_can_skip_the_gateway_check() -> None:
    r = Runner(read_only=True)
    result = r.run(Risk.WRITE, CHANGE, gateway="not-yet-added", check_writable=False)
    assert result.status is OperationStatus.APPLIED
