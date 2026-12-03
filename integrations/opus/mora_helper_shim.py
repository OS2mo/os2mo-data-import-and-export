from dataclasses import dataclass
from functools import lru_cache
from typing import Literal
from typing import NotRequired
from typing import TypedDict
from uuid import UUID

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
