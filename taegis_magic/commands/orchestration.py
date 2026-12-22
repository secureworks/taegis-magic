import logging
from dataclasses import asdict, dataclass, field
from typing import Annotated, Any

import typer
from dataclasses_json import dataclass_json
from taegis_sdk_python.services.trigger_action.types import (
    ExecuteActionInput,
    PlaybookActions,
    PlaybookActionsV2Arguments,
)

from taegis_magic.core.log import tracing
from taegis_magic.core.normalizer import TaegisResult, TaegisResultsNormalizer
from taegis_magic.core.service import get_service
from taegis_magic.core.utils import caller_locals

log = logging.getLogger(__name__)

app = typer.Typer(help="Taegis Orchestration Commands.")


@dataclass_json
@dataclass
class PlaybookActionsNormalizer(TaegisResultsNormalizer):
    """Playbook Actions Normalizer."""

    raw_results: list[PlaybookActions] = field(default_factory=list)

    @property
    def results(self) -> list[dict[str, Any]]:
        """Results."""
        return [asdict(action) for action in self.raw_results]


@dataclass_json
@dataclass
class PlaybookExecutionWrapper:
    """Playbook Execution Wrapper."""

    id: str


@dataclass_json
@dataclass
class PlaybookExecutionNormalizer(TaegisResult):
    """Playbook Execution Normalizer."""

    raw_result: PlaybookExecutionWrapper = field(
        default_factory=lambda: PlaybookExecutionWrapper(id="")
    )

    @property
    def result(self) -> dict[str, Any]:
        """Result."""
        return asdict(self.raw_result)

    @property
    def results(self) -> list[dict[str, Any]]:
        """Results."""
        return [self.result]


@dataclass_json
@dataclass
class PlaybookExecutionLogsNormalizer(TaegisResultsNormalizer):
    """Playbook Execution Logs Normalizer."""

    raw_results: list[dict[str, Any]] = field(default_factory=list)

    @property
    def results(self) -> list[dict[str, Any]]:
        """Results."""
        return self.raw_results


@app.command("list")
@tracing
def list_playbook_actions(
    proactive_response_only: bool = True,
    page: int | None = 1,
    per_page: int | None = 50,
    region: Annotated[str | None, typer.Option(help="Taegis region")] = None,
    tenant: Annotated[str | None, typer.Option(help="Taegis tenant ID")] = None,
):
    """
    List Playbook Actions
    """
    arguments = caller_locals()
    service = get_service(environment=region, tenant_id=tenant)
    all_playbooks = []

    while True:
        playbooks = service.trigger_action.query.playbook_actions_v2(
            PlaybookActionsV2Arguments(
                proactive_response_only=proactive_response_only,
                page=page,
                per_page=per_page,
            )
        )

        if not playbooks.actions:
            break

        all_playbooks.extend(playbooks.actions)

        if per_page is not None and len(playbooks.actions) < per_page:
            break

        page = (page or 1) + 1

    results = PlaybookActionsNormalizer(
        service="trigger_action",
        tenant_id=service.tenant_id,
        region=service.environment,
        raw_results=all_playbooks,
        arguments=arguments,
    )

    return results


@app.command("execute")
@tracing
def execute_playbook_action(
    playbook_action_id: Annotated[
        str, typer.Option(help="Playbook Action ID to execute.")
    ],
    target_resource_id: Annotated[
        str, typer.Option(help="Target resource ID for the action.")
    ],
    investigation_id: Annotated[
        str | None,
        typer.Option(help="Investigation ID to associate with the action."),
    ] = None,
    additional_inputs: Annotated[
        str | None, typer.Option(help="Additional inputs for the action.")
    ] = None,
    reason: Annotated[str | None, typer.Option(help="Reason for action.")] = None,
    region: Annotated[str | None, typer.Option(help="Taegis region")] = None,
    tenant: Annotated[str | None, typer.Option(help="Taegis tenant ID")] = None,
):
    """
    Execute a Playbook Action
    """
    arguments = caller_locals()
    service = get_service(environment=region, tenant_id=tenant)

    input_data = ExecuteActionInput(
        playbook_action_id=playbook_action_id,
        target_resource_id=target_resource_id,
        reason=reason,
        investigation_id=investigation_id,
        additional_inputs=additional_inputs,
    )

    execution = service.trigger_action.mutation.execute_action(input_data)

    execution_wrapper = PlaybookExecutionWrapper(id=execution.id)

    result = PlaybookExecutionNormalizer(
        service="trigger_action",
        tenant_id=service.tenant_id,
        region=service.environment,
        raw_result=execution_wrapper,
        arguments=arguments,
    )

    return result


@app.command("logs")
@tracing
def get_playbook_execution_logs(
    playbook_execution_id: Annotated[
        str, typer.Option(help="Playbook Execution ID to retrieve logs for.")
    ],
    region: Annotated[str | None, typer.Option(help="Taegis region")] = None,
    tenant: Annotated[str | None, typer.Option(help="Taegis tenant ID")] = None,
):
    """
    Get Playbook Execution Logs.
    """
    arguments = caller_locals()
    service = get_service(environment=region, tenant_id=tenant)

    endpoint = "playbookExecutionLogs"
    variables = {"playbookExecutionId": playbook_execution_id}
    output = """
        id
        taskID
        parentID
        message
        children
        statusLogs
    """

    results = service.core.execute_query(
        endpoint=endpoint, variables=variables, output=output
    )
    results_json = results.get("playbookExecutionLogs", [])

    if not isinstance(results_json, list):
        raise TypeError("Results are not a list of dictionaries")

    normalized_results = PlaybookExecutionLogsNormalizer(
        service="playbooks",
        tenant_id=service.tenant_id,
        region=service.environment,
        raw_results=results_json,
        arguments=arguments,
    )

    return normalized_results


if __name__ == "__main__":
    app()
