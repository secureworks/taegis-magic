import logging
from typing import Annotated

import typer

from taegis_magic.core.log import tracing
from taegis_magic.core.normalizer import TaegisResult
from taegis_magic.core.service import get_service
from taegis_magic.core.utils import caller_locals

app = typer.Typer(help="Taegis Subjects Commands.")

log = logging.getLogger(__name__)


@app.command()
@tracing
def current_subject(
    region: Annotated[str | None, typer.Option(help="Taegis region")] = None,
):
    """Get current subject [TDRUser|Client] information."""
    arguments = caller_locals()

    service = get_service(environment=region)

    results = service.subjects.query.current_subject()

    normalized_results = TaegisResult(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results
