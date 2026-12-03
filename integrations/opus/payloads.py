# from collections import OrderedDict
from datetime import datetime

from integrations.opus import opus_helpers
from integrations.opus.mora_helper_shim import CreateAddressPayload
from integrations.opus.mora_helper_shim import CreateEmployeePayload
from integrations.opus.mora_helper_shim import CreateEngagementPayload
from integrations.opus.mora_helper_shim import CreateItUserPayload
from integrations.opus.mora_helper_shim import CreateManagerPayload
from integrations.opus.mora_helper_shim import CreateOrgUnitPayload
from integrations.opus.mora_helper_shim import EditAddressPayload
from integrations.opus.mora_helper_shim import EditAddressPayloadData
from integrations.opus.mora_helper_shim import EditEngagementPayload
from integrations.opus.mora_helper_shim import EditEngagementPayloadData
from integrations.opus.mora_helper_shim import EditItUserPayload
from integrations.opus.mora_helper_shim import EditManagerPayload
from integrations.opus.mora_helper_shim import EditOrgUnitPayload
from integrations.opus.mora_helper_shim import TerminateDetailPayload
from integrations.opus.mora_helper_shim import UuidObject


def create_user(employee, org_uuid, uuid=None) -> CreateEmployeePayload:
    if employee["firstName"] is None and employee["lastName"] is None:
        employee["firstName"] = "Ukendt"
        employee["lastName"] = "Ukendt"
        empl = dict(employee)
        empl.pop("cpr")
        print("No names on user")
        print(empl)
    cpr = opus_helpers.read_cpr(employee)
    payload: CreateEmployeePayload = {
        "givenname": employee["firstName"],
        "surname": employee["lastName"],
        "cpr_no": cpr,
        "org": {"uuid": org_uuid},
    }
    if uuid is not None:
        payload["uuid"] = uuid
    return payload


def edit_engagement(
    data: EditEngagementPayloadData, mo_engagement_uuid: str
) -> EditEngagementPayload:
    payload: EditEngagementPayload = {
        "type": "engagement",
        "uuid": mo_engagement_uuid,
        "data": data,
    }
    return payload


def create_engagement(
    employee, user_uuid, unit_uuid, job_function, engagement_type, validity
) -> CreateEngagementPayload:
    payload: CreateEngagementPayload = {
        "type": "engagement",
        "org_unit": {"uuid": str(unit_uuid)},
        "person": {"uuid": user_uuid},
        "job_function": {"uuid": job_function},
        "engagement_type": {"uuid": engagement_type},
        "user_key": employee["@id"],
        "validity": validity,
    }
    return payload


def create_org_unit(
    unit, unit_user_key, unit_uuid, parent, unit_type, from_date
) -> CreateOrgUnitPayload:
    payload: CreateOrgUnitPayload = {
        "uuid": unit_uuid,
        "user_key": unit_user_key,
        "name": unit["longName"],
        "parent": {"uuid": parent},
        "org_unit_type": {"uuid": unit_type},
        "validity": {"from": from_date, "to": None},
    }
    return payload


def edit_org_unit(
    unit, unit_user_key, unit_uuid, parent, unit_type, from_date
) -> EditOrgUnitPayload:
    payload: EditOrgUnitPayload = {
        "type": "org_unit",
        "data": {
            "uuid": unit_uuid,
            "user_key": unit_user_key,
            "name": unit["longName"],
            "parent": {"uuid": parent},
            "org_unit_type": {"uuid": unit_type},
            "validity": {"from": from_date, "to": None},
        },
    }
    return payload


def terminate_detail(
    uuid: str,
    terminate_date: datetime,
    detail_type: str,
    terminate_from: datetime | None = None,
) -> TerminateDetailPayload:
    """
    Create a payload for terminating details eg. engagements, manager-roles etc.

    Args:
        uuid: string representation of the uuid for the object to be terminated
        terminate_date: the last active date for the object
        detail_type: eg. engagement, address, manager.
        terminate_from: optional first date of termination. If this is set the object will be terminated
        in the interval from terminate_from to terminate_date. This is used to move the startdate of engagements.
        In this case terminal_date will be the last inactive date for the object.
    """
    payload: TerminateDetailPayload = {
        "type": detail_type,
        "uuid": uuid,
        "validity": {"to": terminate_date.strftime("%Y-%m-%d")},  # type: ignore
    }
    if terminate_from:
        payload["validity"]["from"] = terminate_from.strftime("%Y-%m-%d")
    return payload


def terminate_manager(uuid, terminate_date):
    payload = {"type": "manager", "uuid": uuid, "validity": {"to": terminate_date}}
    return payload


def connect_it_system_to_user(
    username, it_system, person_uuid, from_date
) -> CreateItUserPayload:
    payload: CreateItUserPayload = {
        "type": "it",
        "user_key": username,
        "itsystem": {"uuid": it_system},
        "person": {"uuid": person_uuid},
        "validity": {"from": from_date, "to": None},
    }
    return payload


def edit_it_system_username(uuid, username, from_date) -> EditItUserPayload:
    payload: EditItUserPayload = {
        "type": "it",
        "uuid": uuid,
        "data": {
            "user_key": username,
            "validity": {"from": from_date, "to": None},
        },
    }
    return payload


def create_address(
    validity,
    address_type,
    value,
    unit_uuid=None,
    user_uuid=None,
    visibility: UuidObject | None = None,
) -> CreateAddressPayload:
    if unit_uuid is None and user_uuid is None:
        raise Exception("Either unit or user must be specified")
    if unit_uuid and user_uuid:
        raise Exception("Only a unit or a person can be specified")

    payload: CreateAddressPayload = {
        "type": "address",
        "value": value,
        "address_type": address_type,
        "validity": validity,
        "visibility": visibility,
    }

    if unit_uuid is not None:
        payload["org_unit"] = {"uuid": unit_uuid}
    if user_uuid is not None:
        payload["person"] = {"uuid": user_uuid}
    return payload


def edit_address(
    data: EditAddressPayloadData, mo_address_uuid: str
) -> EditAddressPayload:
    payload: EditAddressPayload = {
        "type": "address",
        "uuid": mo_address_uuid,
        "data": data,
    }
    return payload


def create_manager(
    user_key, unit, person, manager_type, level, responsibility, validity
) -> CreateManagerPayload:
    payload: CreateManagerPayload = {
        "type": "manager",
        "user_key": user_key,
        "org_unit": {"uuid": unit},
        "person": {"uuid": person},
        "manager_type": {"uuid": manager_type},
        "manager_level": {"uuid": level},
        "responsibility": [  # OPUS will never give more than one
            {"uuid": responsibility}
        ],
        "validity": validity,
    }
    return payload


def edit_manager(
    object_uuid, unit, person, manager_type, level, responsibility, validity
) -> EditManagerPayload:
    payload: EditManagerPayload = {
        "type": "manager",
        "uuid": object_uuid,
        "data": {
            "org_unit": {"uuid": unit},
            "person": {"uuid": person},
            "manager_type": {"uuid": manager_type},
            "manager_level": {"uuid": level},
            "responsibility": [  # OPUS will never give more than one
                {"uuid": responsibility}
            ],
            "validity": validity,
        },
    }
    return payload
