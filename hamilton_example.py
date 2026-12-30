from hamilton import driver
from pyspark.sql import SparkSession

from hamilton_mermaid.visualize import execution_nodes, write_mermaid_nodes
from hamilton_sample import (
    customer_information,
    customer_information_np,
    customer_information_org,
    postal_address,
)
from hamilton_sample.data import (
    CUSTOMER_INFORMATION_NP_RAW,
    CUSTOMER_INFORMATION_ORG_RAW,
    POSTAL_ADDRESS_RAW,
    CustomerInformationNPRaw,
    CustomerInformationOrgRaw,
    PostalAddressRaw,
    create_data_frame,
)


def main():
    spark: SparkSession = SparkSession.builder.master("local[*]").appName("customer-block").getOrCreate()

    try:
        customer_information_np_raw = create_data_frame(
            spark,
            CUSTOMER_INFORMATION_NP_RAW,
            CustomerInformationNPRaw,
        )
        customer_information_org_raw = create_data_frame(
            spark,
            CUSTOMER_INFORMATION_ORG_RAW,
            CustomerInformationOrgRaw,
        )
        postal_address_raw = create_data_frame(
            spark,
            POSTAL_ADDRESS_RAW,
            PostalAddressRaw,
        )

        dr = (
            driver.Builder()
            .with_modules(
                customer_information_np,
                customer_information_org,
                postal_address,
                customer_information,
            )
            .build()
        )

        final_vars = [
            "customer_information_id",
            "customer_information_enriched",
        ]
        inputs = {
            "customer_information_np_raw": customer_information_np_raw,
            "customer_information_org_raw": customer_information_org_raw,
            "postal_address_raw": postal_address_raw,
        }
        cache = ["customer_information_id"]

        execution_info = execution_nodes(
            driver=dr,
            final_vars=final_vars,
            inputs=inputs,
            cache=cache,
        )

        write_mermaid_nodes(
            execution_info,
            output_path="hamilton_sample/mermaids/nodes_full.mmd",
        )
        write_mermaid_nodes(
            execution_info,
            compress_subgraphs=True,
            output_path="hamilton_sample/mermaids/nodes_compressed.mmd",
        )
        write_mermaid_nodes(
            execution_info,
            only_module="customer_information_np",
            output_path="hamilton_sample/mermaids/customer_information_np.mmd",
        )
        write_mermaid_nodes(
            execution_info,
            only_module="customer_information_org",
            output_path="hamilton_sample/mermaids/customer_information_org.mmd",
        )
        write_mermaid_nodes(
            execution_info,
            only_module="postal_address",
            output_path="hamilton_sample/mermaids/postal_address.mmd",
        )
        write_mermaid_nodes(
            execution_info,
            only_module="customer_information",
            output_path="hamilton_sample/mermaids/customer_information.mmd",
        )

        # result = dr.execute(
        #     final_vars=final_vars,
        #     inputs={
        #         "customer_information_np_raw": customer_information_np_raw,
        #         "customer_information_org_raw": customer_information_org_raw,
        #         "postal_address_raw": postal_address_raw,
        #     },
        # )
        # for n in cache:
        #     result[n].cache()

        # result["customer_information_enriched"].show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
