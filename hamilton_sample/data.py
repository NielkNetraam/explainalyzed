from dataclasses import dataclass, fields

from pyspark.sql import DataFrame, SparkSession


@dataclass
class CustomerInformationNPRaw:
    id: str
    np_name: str
    email: str
    date_of_birth: str
    created_dts: str
    cust_id: str
    rec_valid_from_dts: str
    rec_valid_until_dts: str
    status: str


CUSTOMER_INFORMATION_NP_RAW = [
    CustomerInformationNPRaw(
        id="1",
        np_name="Ada Lovelace",
        email="ada.lovelace@example.com",
        date_of_birth="1999-12-21",
        created_dts="2010-12-21",
        cust_id="cust_id1",
        rec_valid_from_dts="2020-01-01",
        rec_valid_until_dts="2025-01-01",
        status="X",
    ),
    CustomerInformationNPRaw(
        id="1",
        np_name="Ada Lovelace",
        email="ada.lovelace@example.com",
        date_of_birth="1999-12-21",
        created_dts="2010-12-21",
        cust_id="cust_id1",
        rec_valid_from_dts="2025-02-01",
        rec_valid_until_dts="2026-01-01",
        status="Y",
    ),
    CustomerInformationNPRaw(
        id="1",
        np_name="Ada Lovelace",
        email="ada.lovelace@example.com",
        date_of_birth="1999-12-21",
        created_dts="2010-12-21",
        cust_id="cust_id1",
        rec_valid_from_dts="2026-01-01",
        rec_valid_until_dts="2027-01-01",
        status="Z",
    ),
    CustomerInformationNPRaw(
        id="2",
        np_name="Alan Turing",
        email="alan.turing@example.com",
        date_of_birth="1912-06-23",
        created_dts="2015-06-23",
        cust_id="cust_id2",
        rec_valid_from_dts="2020-01-01",
        rec_valid_until_dts="2025-01-01",
        status="Z",
    ),
]


@dataclass
class CustomerInformationOrgRaw:
    id: str
    org_name: str
    email: str
    created_dts: str
    cust_id: str
    rec_valid_from_dts: str
    rec_valid_until_dts: str


CUSTOMER_INFORMATION_ORG_RAW = [
    CustomerInformationOrgRaw(
        id="11",
        org_name="orgAda Lovelace",
        email="orgada.lovelace@example.com",
        created_dts="2010-12-21",
        cust_id="cust_id11",
        rec_valid_from_dts="2020-01-01",
        rec_valid_until_dts="2025-01-01",
    ),
    CustomerInformationOrgRaw(
        id="12",
        org_name="orgAlan Turing",
        email="orgalan.turing@example.com",
        created_dts="2015-06-23",
        cust_id="cust_id12",
        rec_valid_from_dts="2020-01-01",
        rec_valid_until_dts="2025-01-01",
    ),
]


@dataclass
class PostalAddressRaw:
    id: str
    address: str
    postal_code: str
    city: str
    country: str
    rec_valid_from_dts: str
    rec_valid_until_dts: str


POSTAL_ADDRESS_RAW = [
    PostalAddressRaw(
        id="11",
        address="address1",
        postal_code="postal_code1",
        city="city1",
        country="country1",
        rec_valid_from_dts="2020-01-01",
        rec_valid_until_dts="2025-01-01",
    ),
    PostalAddressRaw(
        id="12",
        address="address2",
        postal_code="postal_code2",
        city="city2",
        country="country2",
        rec_valid_from_dts="2020-01-01",
        rec_valid_until_dts="2025-01-01",
    ),
]


def create_data_frame(
    spark: SparkSession,
    data: list,
    dataclass_type: type,
) -> DataFrame:
    """Create a Spark DataFrame from a list of dataclass instances."""
    schema = [field.name for field in fields(dataclass_type)]
    _data = [tuple(getattr(item, field) for field in schema) for item in data]
    return spark.createDataFrame(_data, schema)
