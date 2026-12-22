import inspect
import logging
from collections.abc import Iterable
from typing import Any

import pandas as pd
from taegis_sdk_python import GraphQLService

log = logging.getLogger(__name__)


def caller_locals() -> dict[str, Any]:
    """Return the local variables of the calling function.

    Used by commands to capture the arguments they were invoked with.
    """
    frame = inspect.currentframe()
    caller = frame.f_back if frame else None
    return caller.f_locals if caller else {}


def get_tenant_id_column(df: pd.DataFrame) -> str:
    tenant_column = None
    if "tenant_id" in df.columns:
        tenant_column = "tenant_id"
    elif "tenant.id" in df.columns:
        tenant_column = "tenant.id"
    elif "tenant.id_" in df.columns:
        tenant_column = "tenant.id_"
    elif "event_data.tenant_id" in df.columns:
        tenant_column = "event_data.tenant_id"

    if tenant_column is None:
        raise ValueError("Tenant ID column not found in DataFrame")

    return tenant_column


def get_first_tenant_id(service: GraphQLService) -> str:
    """Get the first tenant ID from the service's current subject.

    Parameters
    ----------
    service : GraphQLService
        The GraphQL service instance.

    Returns
    -------
    str
        The first tenant ID.
    """
    subject = service.subjects.query.current_subject()

    if not subject.role_assignment_data.assigned_tenant_ids:
        raise ValueError(
            "No tenant ID found in the current subject's role assignment data."
        )

    first_tenant_id = subject.role_assignment_data.assigned_tenant_ids[0]

    return first_tenant_id


def remove_output_node(
    output: str, node: str, start: int | None = None, end: int | None = None
) -> str:
    """Remove a GraphQL Output node from the output string.

    Parameters
    ----------
    output : str
        GraphQL output string
    node : str
        Node identifier
    start : Optional[int], optional
        index to start node search useful for nodes sharing a name, by default None
    end : Optional[int], optional
        index to end node search useful for nodes sharing a name, by default None

    Returns
    -------
    str
        Modified output string
    """
    try:
        start_idx = output.index(f" {node} ", start, end) + 1
    except ValueError:
        log.debug(
            f"Failed to remove node '{node}' from GraphQL string, it does not exist. {str}"
        )
        return output

    end_idx = None

    brackets_found = 0
    for idx, char in enumerate(output):
        if idx < start_idx + len(node):
            continue

        if char == " ":
            continue

        if brackets_found == 0 and char != "{":
            end_idx = idx
            break

        if char == "{":
            brackets_found += 1

        elif char == "}":
            brackets_found -= 1

        end_idx = idx + 1

    return output[:start_idx] + output[end_idx:]


def to_dataframe(results: Iterable[dict[str, Any]]) -> pd.DataFrame:
    """Ingest a list of results and convert it to a DataFrame that contains no blank columns.

    Parameters
    ----------
    results : List[Dict[str, Any]]
        A list of dictionary results

    Returns
    -------
    pd.DataFrame
        Returns a dataFrame with no blank columns.
    """

    return pd.json_normalize(list(results), max_level=3).dropna(how="all", axis=1)
