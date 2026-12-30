from dataclasses import dataclass

from pyspark.sql import DataFrame


@dataclass
class Mapper:
    source_name: str
    source_type: str = "string"
    target_type: str = "string"


CI_ORG_MAPPING = {
    "rel_id": Mapper(source_name="id"),
    "name": Mapper(source_name="org_name"),
    "email": Mapper(source_name="email"),
    "creation_dts": Mapper(source_name="created_dts", target_type="timestamp"),
    "ikb_no": Mapper(source_name="ikb_no"),
    "rec_vld_fm_dts": Mapper(
        source_name="rec_valid_from_dts",
        source_type="timestamp",
        target_type="timestamp",
    ),
    "rec_vld_unt_dts": Mapper(
        source_name="rec_valid_until_dts",
        source_type="timestamp",
        target_type="timestamp",
    ),
}


def customer_information_org_mapped(
    customer_information_org_raw: DataFrame,
) -> DataFrame:
    return customer_information_org_raw


def customer_information_org_filtered(
    customer_information_org_mapped: DataFrame,
) -> DataFrame:
    return customer_information_org_mapped


def customer_information_org_filled(
    customer_information_org_filtered: DataFrame,
) -> DataFrame:
    return customer_information_org_filtered


def customer_information_org_consolidate(
    customer_information_org_filled: DataFrame,
) -> DataFrame:
    return customer_information_org_filled


def customer_information_org_deduplicated(
    customer_information_org_consolidate: DataFrame,
) -> DataFrame:
    return customer_information_org_consolidate


def customer_information_org(
    customer_information_org_deduplicated: DataFrame,
) -> DataFrame:
    return customer_information_org_deduplicated
