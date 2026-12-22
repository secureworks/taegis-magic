"""Taegis Magic tenants commands."""

import json
import logging
from dataclasses import asdict, dataclass, field
from typing import Annotated

import typer
from click.exceptions import BadOptionUsage
from dataclasses_json import dataclass_json
from taegis_sdk_python.services.tenants4.types import (
    LicenseLevel,
    OrderDir,
    SubscriptionMatcher,
    TenantEnvironment,
    TenantLabelMatcher,
    TenantLicenseCapability,
    TenantResultOrder,
    TenantResults,
    TenantsQuery,
)

from taegis_magic.core.log import tracing
from taegis_magic.core.normalizer import TaegisResultsNormalizer
from taegis_magic.core.service import get_service
from taegis_magic.core.utils import caller_locals

log = logging.getLogger(__name__)

app = typer.Typer(help="Taegis Tenant Commands.")


@dataclass_json
@dataclass
class TaegisTenantsResultsNormalizer(TaegisResultsNormalizer):
    """Taegis TenantResults normalizer."""

    raw_results: list[TenantResults] = field(default_factory=lambda: [TenantResults()])

    @property
    def results(self):
        return [
            asdict(tenant)
            for result in self.raw_results
            for tenant in result.tenants or []
        ]

    @property
    def total_results(self) -> int:
        return int(self.raw_results[0].total_count or 0) if self.raw_results else -1

    @property
    def results_returned(self) -> int:
        """Number of results returned from service."""
        return len(self.results)


@app.command()
@tracing
def search(
    filter_by_name: Annotated[
        list[str] | None, typer.Option(help="(supports wildcard *) or tenant id")
    ] = None,
    filter_by_tenant: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_region: Annotated[TenantEnvironment | None, typer.Option()] = None,
    filter_by_subscription: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_license_level: Annotated[LicenseLevel | None, typer.Option()] = None,
    filter_by_label_name: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_label_value: Annotated[
        list[str] | None,
        typer.Option(help="--filter-by-label-name is required for use"),
    ] = None,
    filter_by_partner: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_organization: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_mdr_provider: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_hierarchy: Annotated[list[str] | None, typer.Option()] = None,
    filter_by_license_capability_any: Annotated[
        list[TenantLicenseCapability] | None, typer.Option()
    ] = None,
    filter_by_license_capability_all: Annotated[
        list[TenantLicenseCapability] | None, typer.Option()
    ] = None,
    filter_by_license_capability_none: Annotated[
        list[TenantLicenseCapability] | None, typer.Option()
    ] = None,
    sort_by_field: Annotated[TenantResultOrder, typer.Option()] = TenantResultOrder.ID,
    sort_order: Annotated[OrderDir, typer.Option()] = OrderDir.ASC,
    tenant: Annotated[str | None, typer.Option()] = None,
    region: Annotated[str | None, typer.Option()] = None,
):
    """Search Taegis tenants."""
    arguments = caller_locals()

    if filter_by_label_value and not filter_by_label_name:
        raise BadOptionUsage(
            "filter_by_label_value",
            "--filter-by-label-value requires --filter-by-label-name to be set...",
        )

    if len(filter_by_label_name or []) != len(filter_by_label_value or []):
        raise BadOptionUsage(
            "filter_by_label_name",
            "--filter-by-label-name and --filter-by-label-value must have the same number of elements",
        )

    service = get_service(environment=region, tenant_id=tenant)

    max_results = 2500

    log.info("Polling page: 1")

    result = service.tenants4.query.tenants(
        TenantsQuery(
            count=max_results,
            names=filter_by_name,
            ids=filter_by_tenant,
            hierarchies=filter_by_hierarchy,
            partners=filter_by_partner,
            organizations=filter_by_organization,
            mdr_providers=filter_by_mdr_provider,
            labels_match=(
                [
                    TenantLabelMatcher(name=name, value=value)
                    for name, value in zip(filter_by_label_name, filter_by_label_value)
                ]
                if filter_by_label_name and filter_by_label_value
                else None
            ),
            enabled_in_environments=[filter_by_region] if filter_by_region else None,
            subscriptions_match=(
                [SubscriptionMatcher(name=name) for name in filter_by_subscription]
                if filter_by_subscription
                else None
            ),
            license_level=filter_by_license_level,
            license_capabilities_any=filter_by_license_capability_any,  # ty: ignore[invalid-argument-type]
            license_capabilities_all=filter_by_license_capability_all,  # ty: ignore[invalid-argument-type]
            license_capabilities_none=filter_by_license_capability_none,  # ty: ignore[invalid-argument-type]
            order_by=sort_by_field,
            order_dir=sort_order,
        )
    )

    results = [result]

    while result.has_more:
        log.info(f"Polling cursor: {result.cursor_pos}")

        result = service.tenants4.query.tenants(
            TenantsQuery(
                after_cursor=result.cursor_pos,
                count=max_results,
                names=filter_by_name,
                ids=filter_by_tenant,
                hierarchies=filter_by_hierarchy,
                partners=filter_by_partner,
                organizations=filter_by_organization,
                mdr_providers=filter_by_mdr_provider,
                labels_match=(
                    [
                        TenantLabelMatcher(name=name, value=value)
                        for name, value in zip(
                            filter_by_label_name, filter_by_label_value
                        )
                    ]
                    if filter_by_label_name and filter_by_label_value
                    else None
                ),
                enabled_in_environments=[filter_by_region]
                if filter_by_region
                else None,
                subscriptions_match=(
                    [SubscriptionMatcher(name=name) for name in filter_by_subscription]
                    if filter_by_subscription
                    else None
                ),
                license_level=filter_by_license_level,
                license_capabilities_any=filter_by_license_capability_any,  # ty: ignore[invalid-argument-type]
                license_capabilities_all=filter_by_license_capability_all,  # ty: ignore[invalid-argument-type]
                license_capabilities_none=filter_by_license_capability_none,  # ty: ignore[invalid-argument-type]
                order_by=sort_by_field,
                order_dir=sort_order,
            )
        )

        results.append(result)

    normalized_results = TaegisTenantsResultsNormalizer(
        raw_results=results,
        service="tenants",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


if __name__ == "__main__":
    rv = app(standalone_mode=False)
    print(json.dumps(rv.results))
