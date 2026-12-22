"""Taegis Magic search commands."""

import logging
import time
from dataclasses import asdict, dataclass, field
from typing import Annotated, Any

import typer
from dataclasses_json import dataclass_json
from taegis_sdk_python.config import get_config
from taegis_sdk_python.services.llm_service.types import (
    ExamplePromptCatalog,
    NLSearchFeedbackV2,
    NLSearchInputsV2,
    NLSearchRating,
)
from taegis_sdk_python.services.results.types import SearchResultPage
from taegis_sdk_python.services.search.types import (
    CreateSearchInput,
    SearchExecutionStatus,
    SearchV2,
)

from taegis_magic.commands.configure import QUERIES_SECTION
from taegis_magic.commands.utils.nl_queries import (
    clear_nl_search_queries,
    delete_nl_search_query,
    insert_nl_search_query,
    list_nl_search_queries,
)
from taegis_magic.core.log import tracing
from taegis_magic.core.macros import resolve_tenants
from taegis_magic.core.normalizer import (
    DataFrameNormalizer,
    TaegisResult,
    TaegisResults,
    TaegisResultsNormalizer,
    merge_normalizer_results,
)
from taegis_magic.core.service import get_service
from taegis_magic.core.utils import caller_locals

log = logging.getLogger(__name__)

CONFIG = get_config()
if not CONFIG.has_section(QUERIES_SECTION):
    CONFIG.add_section(QUERIES_SECTION)

app = typer.Typer(help="Taegis Search Commands.")


class NLSearchPromptCategories(TaegisResult):
    """Tenant Profiles single response normalizer."""

    raw_results: ExamplePromptCatalog

    @property
    def results(self):
        return [asdict(r) for r in self.raw_results.categories or []]


@dataclass_json
@dataclass
class SearchResultsNormalizer(TaegisResultsNormalizer):
    """Taegis Search (createSearch) Normalizer."""

    raw_results: list[SearchResultPage] = field(default_factory=list)
    search_result: SearchV2 = field(default_factory=SearchV2)
    query: str = ""

    @property
    def results(self) -> list[dict[str, Any]]:
        """Search result rows; falls back to partitions/search metadata."""
        log.debug("Calling SearchResultsNormalizer.results...")
        return [row for page in self.raw_results or [] for row in (page.values or [])]

    @property
    def search_urn(self) -> str | None:
        """Search URN."""
        return self.search_result.urn

    @property
    def history_id(self) -> str | None:
        """Search history ID."""
        return self.search_result.history_id if self.search_result else None

    @property
    def status(self) -> str:
        """Search execution status."""
        if not self.search_result:
            return "Error"

        status = self.search_result.status
        return status.value if status else "Error"

    @property
    def total_results(self) -> int:
        """Total results reported by the Results service (-1 on error)."""
        if not self.raw_results:
            return -1

        totals = self.raw_results[0].totals
        if not totals or not totals.total or totals.total.value is None:
            return -1

        return totals.total.value

    @property
    def results_returned(self) -> int:
        """Number of results returned (-1 on error)."""
        return len(self.results) if self.raw_results else -1


@app.command(name="generate")
@tracing
def nl_search_generate(
    cell: Annotated[
        str, typer.Option(help="Natural language query to convert to Taegis QL")
    ],
    limit: Annotated[int | None, typer.Option(help="Limit number of results")] = None,
    database: Annotated[str, typer.Option()] = ":memory:",
    tenant: Annotated[str | None, typer.Option(help="Taegis Tenant")] = None,
    region: Annotated[str | None, typer.Option(help="Taegis Region")] = None,
):
    """Generate Taegis QL from natural language query."""
    service = get_service(tenant_id=tenant, environment=region)

    if limit:
        log.warning(
            "The 'limit' parameter is not currently supported by the Taegis Search API and will be ignored."
        )

    results = service.llm_service.query.nl_search_v2(
        in_=NLSearchInputsV2(
            query=cell,
        )
    )

    insert_nl_search_query(database, cell, results)

    return TaegisResult(
        raw_results=results,
        service="search",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments={
            "cell": cell,
            "limit": limit,
            "region": region,
        },
    )


@app.command(name="list")
@tracing
def nl_search_list(
    database: str = ":memory:",
):
    """List previous natural language search queries."""
    arguments = caller_locals()

    df = list_nl_search_queries(database)

    return DataFrameNormalizer(
        raw_results=df,
        service="search",
        tenant_id="N/A",
        region="N/A",
        arguments=arguments,
    )


@app.command(name="delete")
@tracing
def nl_search_delete(
    query_id: Annotated[str, typer.Option()],
    database: str = ":memory:",
):
    """Remove a Taegis search query by id."""
    arguments = caller_locals()
    delete_nl_search_query(database, query_id)

    results = list_nl_search_queries(database)

    normalized_results = DataFrameNormalizer(
        raw_results=results,
        service="investigations",
        tenant_id="N/A",
        region="N/A",
        arguments=arguments,
    )

    return normalized_results


@app.command(name="clear")
@tracing
def nl_search_clear(
    database: Annotated[str, typer.Option()] = ":memory:",
):
    """Remove all Taegis search queries."""
    arguments = caller_locals()
    clear_nl_search_queries(database)

    results = list_nl_search_queries(database)

    normalized_results = DataFrameNormalizer(
        raw_results=results,
        service="investigations",
        tenant_id="N/A",
        region="N/A",
        arguments=arguments,
    )

    return normalized_results


@app.command(name="feedback")
@tracing
def nl_search_feedback(
    rating: Annotated[
        NLSearchRating, typer.Argument(help="Rating of the generated query response.")
    ],
    query_id: Annotated[
        str,
        typer.Option(
            help="ID of the search query to provide feedback for.  @last for the most recent query."
        ),
    ] = "@last",
    comment: Annotated[
        str | None,
        typer.Option(help="Additional feedback about the generated query response."),
    ] = None,
    suggestion: Annotated[
        str | None,
        typer.Option(help="Suggested improvements to the generated query response."),
    ] = None,
    region: Annotated[str | None, typer.Option(help="Taegis Region")] = None,
):
    """Provide feedback about a Taegis search query."""

    arguments = caller_locals()
    service = get_service(environment=region)

    if query_id == "@last":
        df = list_nl_search_queries(":memory:")
        if df.empty:
            raise ValueError("No previous search queries found to provide feedback on.")
        query_id = df.sort_values(by="inserted_time", ascending=False).iloc[0].id

    results = service.llm_service.mutation.nl_search_feedback_v2(
        in_=NLSearchFeedbackV2(
            id_=query_id,
            modified=suggestion,
            feedback_comment=comment,
            rating=rating,
        )
    )

    normalized_results = TaegisResult(
        raw_results=results,
        service="investigations",
        tenant_id="N/A",
        region="N/A",
        arguments=arguments,
    )

    return normalized_results


@app.command(name="prompt-categories")
@tracing
def nl_search_prompt_categories(
    region: Annotated[str | None, typer.Option(help="Taegis Region")] = None,
):
    """List example prompt categories for Taegis Search."""
    arguments = caller_locals()
    service = get_service(environment=region)

    results = service.llm_service.query.example_prompt_catalog()

    return NLSearchPromptCategories(
        raw_results=results,
        service="search",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )


@app.command(name="prompts")
@tracing
def nl_search_prompts(
    region: Annotated[str | None, typer.Option(help="Taegis Region")] = None,
):
    """List example prompts for Taegis Search."""
    arguments = caller_locals()
    service = get_service(environment=region)

    results = service.llm_service.query.example_prompts()

    return TaegisResults(
        raw_results=results,
        service="search",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )


def _query_single_tenant(
    cell: str,
    region: str | None,
    tenant_id: str | None,
    limit: int = 10000,
    ai: bool = False,
    database: str = ":memory:",
) -> SearchResultsNormalizer:
    """Create a Taegis search against a single tenant and fetch its results."""
    service = get_service(environment=region, tenant_id=tenant_id)

    if ai:
        llm_results = service.llm_service.query.nl_search_v2(
            in_=NLSearchInputsV2(query=cell)
        )
        log.info(f"LLM Search Results: {llm_results}")

        if not llm_results.ql:
            raise ValueError("LLM did not return a query. Cannot proceed with search.")

        insert_nl_search_query(database, cell, llm_results)
        cell = llm_results.ql

    search_ = service.search.mutation.create_search(
        CreateSearchInput(
            text=cell,
            metadata={
                "callerName": CONFIG[QUERIES_SECTION].get(
                    "callername", fallback="Taegis Magic"
                ),
            },
        )
    )

    while search_.urn and search_.status in (
        SearchExecutionStatus.QUEUED,
        SearchExecutionStatus.IN_PROGRESS,
    ):
        if search_.status == SearchExecutionStatus.QUEUED:
            time.sleep(30)
        elif search_.status == SearchExecutionStatus.IN_PROGRESS:
            time.sleep(5)
        search_ = service.search.query.search(search_.urn)

    result_pages: list[SearchResultPage] = []
    if search_.status == SearchExecutionStatus.COMPLETE and search_.urn:
        cursor = None
        returned = 0
        while returned < limit:
            page = service.results.query.search_results(
                search_.urn, cursor=cursor, limit=min(limit - returned, 1000)
            )
            result_pages.append(page)
            returned += len(page.values or [])
            cursor = page.next_cursor
            if not cursor or not page.values:
                break
    else:
        log.warning(
            f"Search {search_.urn} did not complete (status: {search_.status})."
        )

    return SearchResultsNormalizer(
        raw_results=result_pages,
        search_result=search_,
        service="search",
        tenant_id=service.tenant_id,
        region=service.environment,
        query=cell,
        arguments={
            "cell": cell,
            "region": service.environment,
            "tenant": service.tenant_id,
            "limit": limit,
        },
    )


@app.command(name="query")
@tracing
def query(
    cell: str | None = None,
    region: str | None = None,
    tenant: str | None = None,
    limit: Annotated[int, typer.Option(help="Maximum results to retrieve.")] = 10000,
    database: Annotated[str, typer.Option()] = ":memory:",
    ai: Annotated[bool, typer.Option()] = False,
) -> TaegisResultsNormalizer | None:
    """
    Create a Taegis search using the Search service (createSearch).

    When the search is COMPLETE, results are read from the Results service.
    Use --ai to treat the cell as natural language and convert it to Taegis QL.
    Supports @macro syntax in --tenant to search across multiple tenants.
    """
    if not cell:
        cell = ""

    tenant_ids = resolve_tenants(tenant, region)

    all_results = [
        _query_single_tenant(cell, region, tid, limit, ai, database)
        for tid in tenant_ids
    ]

    if len(all_results) == 1:
        return all_results[0]

    return merge_normalizer_results(all_results)
