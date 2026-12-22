"""Taegis Magic users commands."""

import logging
from dataclasses import asdict, field
from pprint import pprint
from typing import Annotated, Any

import typer
from taegis_sdk_python.services.users.types import (
    TDRUserInviteInput,
    TDRUsersLanguage,
    TDRUsersSearchInput,
    TDRUsersSearchResults,
    TDRUserTrialInviteInput,
)

from taegis_magic.commands.clients import ROLE_MAP, Roles
from taegis_magic.core.log import tracing
from taegis_magic.core.normalizer import TaegisResultsNormalizer
from taegis_magic.core.service import get_service
from taegis_magic.core.utils import caller_locals

app = typer.Typer(help="Taegis User Commands.")

log = logging.getLogger(__name__)


class TaegisUserResultsNormalizer(TaegisResultsNormalizer):
    raw_results: Any = field(default=None)

    @property
    def results(self):
        return [asdict(self.raw_results)]


class TaegisUsersResultsNormalizer(TaegisResultsNormalizer):
    raw_results: list[Any] = field(default_factory=list)

    @property
    def results(self):
        return [asdict(r) for r in self.raw_results]


class TaegisUserSearchResultsNormalizer(TaegisResultsNormalizer):
    raw_results: TDRUsersSearchResults = field(
        default_factory=lambda: TDRUsersSearchResults()
    )

    @property
    def results(self):
        return [asdict(user) for user in self.raw_results.results or []]


@app.command()
@tracing
def search(
    email: Annotated[list[str] | None, typer.Option()] = None,
    role: Annotated[list[Roles] | None, typer.Option()] = None,
    status: str | None = None,
    tenant_status: str | None = None,
    name: str | None = None,
    tenant: str | None = None,
    region: str | None = None,
):
    """Search for users."""
    arguments = caller_locals()
    service = get_service(environment=region, tenant_id=tenant)

    if email:
        email_partials = [e for e in email if "%" in e]

        try:
            email_match = next(iter(email_partials))
        except StopIteration:
            email_match = None

        emails = [e for e in email if e not in email_partials]

        if email_match:
            if len(email_partials) > 1:
                log.warning(
                    "Only a single '%' email filter may be used at time.  Dropping remaining partials..."
                )

            if emails:
                log.warning(
                    "Cannot search for partial emails and full emails in the same search.  Dropping full emails..."
                )

            emails = None
    else:
        email_match = None
        emails = None

    if role:
        roles = [ROLE_MAP[r.value] for r in role]
    else:
        roles = None

    results = service.users.query.tdr_users_search(
        TDRUsersSearchInput(
            email=email_match,
            emails=emails,
            role_ids=roles,
            status=status,
            tenant_status=tenant_status,
            name=name,
        )
    )

    normalized_results = TaegisUserSearchResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


@app.command()
@tracing
def support_pin(region: str | None = None):
    """Get a PIN for Taegis support calls."""
    arguments = caller_locals()
    service = get_service(environment=region)

    results = service.users.query.get_support_pin()

    normalized_results = TaegisUserResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


@app.command()
@tracing
def verify_support_pin(pin: str, region: str | None = None):
    """Verify users associated with PIN for Taegis support calls."""
    arguments = caller_locals()
    service = get_service(environment=region)

    results = service.users.query.get_support_pin_verification(pin)

    normalized_results = TaegisUsersResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


@app.command()
@tracing
def current_user(region: str | None = None):
    """Get current user information."""
    arguments = caller_locals()
    service = get_service(environment=region)

    results = service.users.query.current_tdruser()

    normalized_results = TaegisUserResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


@app.command()
@tracing
def invite_users(
    email: Annotated[list[str], typer.Option()],
    role: Annotated[Roles, typer.Option()] = Roles.analyst,
    language: Annotated[TDRUsersLanguage, typer.Option()] = TDRUsersLanguage.EN,
    tenant: Annotated[str | None, typer.Option()] = None,
    region: Annotated[str | None, typer.Option()] = None,
):
    """Invite users to Taegis."""
    arguments = caller_locals()
    service = get_service(environment=region, tenant_id=tenant)

    results = service.users.mutation.invite_tdr_users(
        invites=[
            TDRUserInviteInput(email=e, role_id=ROLE_MAP[role.value], language=language)
            for e in email
        ]
    )

    normalized_results = TaegisUsersResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


@app.command()
@tracing
def invite_trial_user(
    email: Annotated[str, typer.Option()],
    trial_tenant: Annotated[str, typer.Option()],
    language: Annotated[TDRUsersLanguage, typer.Option()] = TDRUsersLanguage.EN,
    tenant: Annotated[str | None, typer.Option()] = None,
    region: Annotated[str | None, typer.Option()] = None,
):
    """Invite users to Taegis."""
    arguments = caller_locals()
    service = get_service(environment=region, tenant_id=tenant)

    results = service.users.mutation.invite_trial_tdr_user(
        invites=TDRUserTrialInviteInput(
            email=email,
            tenant_id=trial_tenant,
            language=language,
        )
    )

    normalized_results = TaegisUsersResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


@app.command()
@tracing
def validate_support_pin(email: str, pin: str, region: str | None = None):
    """Validate a user's support pin."""
    arguments = caller_locals()
    service = get_service(environment=region)

    results = service.users.mutation.validate_support_pin(
        email=email,
        support_pin=pin,
    )

    normalized_results = TaegisUserResultsNormalizer(
        raw_results=results,
        service="users",
        tenant_id=service.tenant_id,
        region=service.environment,
        arguments=arguments,
    )

    return normalized_results


if __name__ == "__main__":
    rv = app(standalone_mode=False)
    pprint(rv)
