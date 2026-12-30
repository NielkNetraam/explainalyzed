from pyspark.sql import DataFrame


def postal_address_mapped(postal_address_raw: DataFrame) -> DataFrame:
    return postal_address_raw


def postal_address_filtered(postal_address_mapped: DataFrame) -> DataFrame:
    return postal_address_mapped


def postal_address_filled(postal_address_filtered: DataFrame) -> DataFrame:
    return postal_address_filtered


def postal_address_consolidate(postal_address_filled: DataFrame) -> DataFrame:
    return postal_address_filled


def postal_address_deduplicated(postal_address_consolidate: DataFrame) -> DataFrame:
    return postal_address_consolidate


def postal_address(
    postal_address_deduplicated: DataFrame,
) -> DataFrame:
    return postal_address_deduplicated
