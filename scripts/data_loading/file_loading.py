import logging
import os

from scripts.data_transformation.file_transformation_cleansed import (
    get_transformed_dataframes,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CLEANSED_PATH = os.environ.get(
    "CLEANSED_PATH",
    "cleansed"
)


def load_cleansed_data():

    logger.info("Starting cleansed layer load...")

    transformed_dataframes = get_transformed_dataframes()

    for table_name, df in transformed_dataframes.items():

        output_path = os.path.join(CLEANSED_PATH, table_name)

        logger.info(f"Writing {table_name} to {output_path}")

        (
            df.write
            .mode("overwrite")
            .parquet(output_path)
        )

    logger.info("Cleansed layer load completed")


if __name__ == "__main__":
    load_cleansed_data()