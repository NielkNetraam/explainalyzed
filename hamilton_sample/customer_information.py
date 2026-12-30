from pyspark.sql import DataFrame
from pyspark.sql import functions as f


def customer_information(
    customer_information_np: DataFrame,
    customer_information_org: DataFrame,
) -> DataFrame:
    return customer_information_np.unionByName(
        customer_information_org,
        allowMissingColumns=True,
    )


def customer_information_id(customer_information: DataFrame) -> DataFrame:
    return customer_information.groupBy("rel_id").agg(
        f.max_by("cust_id", "rec_vld_fm_dts").alias("cust_id"),
    )


def customer_information_with_ikb_no(
    customer_information: DataFrame,
    customer_information_id: DataFrame,
) -> DataFrame:
    return customer_information.withColumnRenamed("cust_id", "cust_id_original").join(
        customer_information_id,
        on=["rel_id"],
        how="left",
    )


def customer_information_enriched(
    customer_information_with_ikb_no: DataFrame,
    postal_address: DataFrame,
) -> DataFrame:
    customer = customer_information_with_ikb_no.alias("ci")
    address = postal_address.alias("pa")
    return customer.join(
        address,
        on=(
            (f.col("ci.rel_id") == f.col("pa.rel_id"))
            & (f.col("pa.rec_vld_fm_dts") <= f.col("ci.rec_vld_fm_dts"))
            & (f.col("pa.rec_vld_unt_dts").isNull() | (f.col("pa.rec_vld_unt_dts") > f.col("ci.rec_vld_fm_dts")))
        ),
        how="left",
    )
