from dataclasses import dataclass
from functools import lru_cache
from typing import Literal
from typing import NotRequired
from typing import TypedDict
from uuid import UUID

import structlog
from os2mo_helpers.mora_helpers import MoraHelper
from requests import Response

logger = structlog.stdlib.get_logger()

Validity = TypedDict("Validity", {"from": str, "to": str | None})


class UuidObject(TypedDict):
    """Some objects returned by service API only have a "uuid" field, or that's
    the only field we care about."""

    uuid: str


class MoObject(TypedDict):
    """Most objects returned by service API have at least these fields."""

    uuid: str
    user_key: str


class User(TypedDict):
    uuid: str
    givenname: str
    surname: str


class Engagement(TypedDict):
    uuid: str
    user_key: str
    validity: Validity


# returned by service/o/{}/it
# see: https://git.magenta.dk/rammearkitektur/os2mo/-/blob/ca0862d9d9e19acef28759042e4451ba25a3354b/mora/service/shimmed/it_systems.py
class ItSystem(TypedDict):
    uuid: str
    user_key: str
    name: str
    system_type: None


class Address(TypedDict):
    uuid: str
    user_key: str
    address_type: UuidObject
    value: str


# https://git.magenta.dk/rammearkitektur/os2mo/-/blob/ca0862d9d9e19acef28759042e4451ba25a3354b/mora/graphapi/shim.py#L182-191
# https://git.magenta.dk/rammearkitektur/os2mo/-/blob/ca0862d9d9e19acef28759042e4451ba25a3354b/mora/graphapi/gmodels/mo/details/address.py
class ReformattedAddress(TypedDict):
    uuid: str
    type: str
    value: str


class CondensedAddress(TypedDict):
    uuid: str
    value: str


class ManagerFunction(TypedDict):
    uuid: str
    user_key: str
    org_unit: MoObject
    person: MoObject
    manager_type: MoObject
    manager_level: MoObject
    responsibility: list[MoObject]
    validity: Validity


class CreateAddressPayload(TypedDict):
    type: Literal["address"]
    address_type: UuidObject
    value: str
    validity: Validity
    visibility: UuidObject | None
    org: NotRequired[UuidObject]
    org_unit: NotRequired[UuidObject]
    person: NotRequired[UuidObject]


class CreateEngagementPayload(TypedDict):
    type: Literal["engagement"]
    org_unit: UuidObject
    person: UuidObject
    job_function: UuidObject
    engagement_type: UuidObject
    user_key: str
    validity: Validity


class CreateItUserPayload(TypedDict):
    type: Literal["it"]
    user_key: str
    itsystem: UuidObject
    person: UuidObject
    validity: Validity


class CreateManagerPayload(TypedDict):
    type: Literal["manager"]
    user_key: str
    org_unit: UuidObject
    person: UuidObject
    manager_type: UuidObject
    manager_level: UuidObject
    responsibility: list[UuidObject]
    validity: Validity


class CreateOrgUnitPayload(TypedDict):
    uuid: str
    user_key: str
    name: str
    parent: UuidObject
    org_unit_type: UuidObject
    validity: Validity


class CreateEmployeePayload(TypedDict):
    uuid: NotRequired[str]
    givenname: str
    surname: str
    cpr_no: object
    org: UuidObject


class EditAddressPayloadData(TypedDict):
    validity: Validity
    value: str
    address_type: UuidObject
    visibility: NotRequired[UuidObject]


class EditAddressPayload(TypedDict):
    type: Literal["address"]
    uuid: str
    data: EditAddressPayloadData


class EditOrgUnitPayloadData(TypedDict):
    uuid: str
    user_key: str
    name: str
    parent: UuidObject
    org_unit_type: UuidObject
    validity: Validity


class EditOrgUnitPayload(TypedDict):
    type: Literal["org_unit"]
    data: EditOrgUnitPayloadData


class EditEngagementPayloadData(TypedDict):
    engagement_type: UuidObject
    job_function: UuidObject
    org_unit: UuidObject
    validity: Validity


class EditEngagementPayload(TypedDict):
    type: Literal["engagement"]
    uuid: str
    data: EditEngagementPayloadData


class EditItUserPayloadData(TypedDict):
    user_key: str
    validity: Validity


class EditItUserPayload(TypedDict):
    type: Literal["it"]
    uuid: str
    data: EditItUserPayloadData


class EditManagerPayloadData(TypedDict):
    org_unit: UuidObject
    person: UuidObject
    manager_type: UuidObject
    manager_level: UuidObject
    responsibility: list[UuidObject]
    validity: Validity


class EditManagerPayload(TypedDict):
    type: Literal["manager"]
    uuid: str
    data: EditManagerPayloadData


class TerminateDetailPayload(TypedDict):
    type: str
    uuid: str
    validity: Validity


@dataclass
class MoraHelperShim:
    _helper: MoraHelper

    def __init__(
        self,
        hostname: str,
        use_cache: bool = True,
        client_id: str | None = None,
        client_secret: str | None = None,
        auth_server: str | None = None,
        auth_realm: str | None = None,
    ):
        self._helper = MoraHelper(
            hostname=hostname,
            use_cache=use_cache,
            client_id=client_id,
            client_secret=client_secret,
            auth_server=auth_server,
            auth_realm=auth_realm,
        )

    # e/{}/details/address
    # e/{}/details/manager?at=
    def _mo_lookup(self, uuid: str, url: str) -> list[Address] | list[ManagerFunction]:
        return self._helper._mo_lookup(uuid, url)

    # details/create <---
    # details/edit
    # ou/create
    # e/create
    # details/terminate
    def _mo_post(
        self,
        url: Literal["details/create"]
        | Literal["details/edit"]
        | Literal["ou/create"]
        | Literal["e/create"]
        | Literal["details/terminate"],
        payload: CreateAddressPayload
        | CreateEngagementPayload
        | CreateItUserPayload
        | CreateManagerPayload
        | CreateEmployeePayload
        | CreateOrgUnitPayload
        | EditAddressPayload
        | EditEngagementPayload
        | EditItUserPayload
        | EditManagerPayload
        | EditOrgUnitPayload
        | TerminateDetailPayload,
    ) -> Response:
        return self._helper._mo_post(url, payload)

    @lru_cache(maxsize=None)
    def ensure_class_in_facet(
        self,
        facet: str,
        bvn: str,
        *args,
        title: str | None = None,
        scope: str | None = "TEXT",
        uuid: UUID | None = None,
        owner: UUID | None = None,
        **kwargs,
    ) -> UUID:
        assert len(args) == 0, "leftover args"
        assert len(kwargs) == 0, "leftover kwargs"
        return self._helper.ensure_class_in_facet(
            facet,
            bvn,
            title=title,
            scope=scope,
            uuid=uuid,
            owner=owner,
        )

    def read_organisation(self) -> str:
        return self._helper.read_organisation()

    def read_it_systems(self) -> list[ItSystem]:
        return self._helper.read_it_systems()

    # TODO: taken from https://git.magenta.dk/rammearkitektur/os2mo-triggers/os2mo-amqp-trigger-calculate-primary/-/merge_requests/35/diffs?commit_id=13c125b29ddd59e1606047b16dd3a1c740f135a4
    def read_classes_in_facet(self, facet: str) -> tuple[list[MoObject], str]:
        return self._helper.read_classes_in_facet(facet)

    def read_ou_address(
        self, uuid, scope: Literal[None], return_all: Literal[True]
    ) -> list[ReformattedAddress]:
        return self._helper.read_ou_address(uuid, scope, return_all)  # type: ignore

    def read_ou(self, uuid: str) -> MoObject:
        return self._helper.read_ou(uuid)  # type: ignore

    def read_ou_root(self, org: str) -> list[UuidObject]:
        return self._helper.read_ou_root(org)

    def get_e_itsystems(self, e_uuid, it_system_uuid) -> list[MoObject]:
        return self._helper.get_e_itsystems(e_uuid, it_system_uuid)

    def read_user(
        self, user_cpr: str, use_cache: Literal[False] | None = None
    ) -> User | None:
        # pay attention to use_cache: `None` and `False` have different semantics!
        return self._helper.read_user(user_cpr, use_cache=use_cache)

    def read_user_engagement(self, uuid, read_all: Literal[True]) -> list[Engagement]:
        """Alias for read_user_egagements"""
        return self.read_user_engagements(uuid, read_all)

    def read_user_engagements(self, uuid, read_all: Literal[True]) -> list[Engagement]:
        return self._helper.read_user_engagements(uuid, read_all=read_all)

    # TODO: copied from calculate primary
    # async def read_classes_in_facet(self, facet: str) -> tuple[list[ClassDict], str]:
    #     res = await self._gql_client.get_facet_classes_by_user_key(facet)
    #     classes: list[ClassDict] = [
    #         {"user_key": validity.user_key, "uuid": str(validity.uuid)}
    #         for obj in res.classes.objects
    #         for validity in obj.validities
    #     ]
    #     facets = (
    #         str(validity.uuid)
    #         for obj in res.facets.objects
    #         for validity in obj.validities
    #     )

    #     # graphql may return multiple facets for a given user key, because
    #     # user keys aren't unique and because bitemporality. Instead of returning
    #     # a random UUID, we assert that they are all the same.
    #     facet_uuid = first(facets)
    #     assert all(
    #         facet == facet_uuid for facet in facets
    #     ), "facet user_key to UUID mapping is ambiguous"

    #     return (classes, facet_uuid)
