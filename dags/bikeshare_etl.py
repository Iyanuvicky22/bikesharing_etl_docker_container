from airflow.decorators import dag, task
from datetime import datetime, timedelta
from airflow.sdk import Variable
from airflow.exceptions import AirflowException


RAW_DATAPATH = "data/raw/202212-capitalbikeshare-tripdata.csv"


default_args = {
    "owner": "Iyanuvicky",
    "retries": 5,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="bikeshare_etl_iyanuoluwa_v09",
    default_args=default_args,
    start_date=datetime(2025, 5, 9),
    schedule="0 10 * * 1",
)


def bikesharing_etl():
    """
    Bike sharing containerized ETL pipeline to identify
    """
    @task
    def extract_from_url():
        """
        Extract data from URL
        Args:
            url (str): S3 bucket with transport data
        """
        from io import BytesIO
        from zipfile import ZipFile
        import requests
        from airflow.sdk import Variable
        from logs.logger import get_general_logger

        debugger_logger = get_general_logger()
        FILEPATH = Variable.get("DATA_URL")

        url = FILEPATH
        output_path = "../data/raw"

        try:
            url = FILEPATH
            res = requests.get(url, timeout=20)
            if res.status_code == 200:
                with ZipFile(BytesIO(res.content)) as zip_file:
                    zip_file.extractall(path=output_path)
            debugger_logger.info("Data Successfully Downloaded! CONGRATULATIONS DATA ENGINEER!!!")
            return output_path
        except Exception as e:
            debugger_logger.error("Error Downloading Data from S3 Bucket!", e)

    @task
    def transform_df() -> str:
        import pandas as pd
        from logs.logger import get_general_logger

        debugger_logger = get_general_logger()
        LOCAL_PATH = "../data"
        RAW_DATAPATH = "C:/Users/APIN PC/OneDrive/Documents/DS/DE_Inter/etl_cap_stone/data/raw/202212-capitalbikeshare-tripdata.csv"
        CURRENT_TIME = datetime.now().strftime("%d-%m-%Y")
        try:
            df = pd.read_csv(RAW_DATAPATH)
            df["started_at"] = pd.to_datetime(df["started_at"], errors="coerce")
            df["ended_at"] = pd.to_datetime(df["ended_at"], errors="coerce")
            df["trip_duration"] = (df["ended_at"] - df["started_at"]).dt.total_seconds()
            df["start_time"] = df["started_at"].dt.hour
            df["week_of_operation"] = df["started_at"].dt.isocalendar().week
            output_path = f"{LOCAL_PATH}/{CURRENT_TIME}_transformed_data.parquet"
            df.to_parquet(output_path)
            debugger_logger.info(f"Data Transformation successful. Data's shape is {df.shape}")
            return output_path
        except Exception as e:
            debugger_logger.error("Error in data transformation", e)

    @task
    def stream_logs(filepath: str):
        import pandas as pd
        from logs.logger import get_general_logger, get_stream_logger
        from airflow.exceptions import AirflowException
        
        if not filepath:
            raise AirflowException("Input for streaming not a parquet filepath!!!")

        df = pd.read_parquet(filepath)

        debugger_logger = get_general_logger()
        logger = get_stream_logger()

        def stream_trips(df_):
            for _, row in df_.iterrows():
                yield row
        try:
            for trip in stream_trips(df):
                duration_mins = trip["trip_duration"] / 60
                trip_start_time = trip["start_time"]

                if duration_mins > 45:
                    logger.warning(
                        f"Ride above expected threshold detected! Duration: {duration_mins:.2f} minutes, Ride_ID: {trip['ride_id']}"
                    )
                if trip["member_casual"] == "casual" and trip_start_time == 0:
                    logger.warning(
                        f"Midnight ride by a casual rider detected! Ride_id: {trip['ride_id']}, station: {trip['start_station_name']}, end_station: {trip['end_station_name']}"
                    )
            debugger_logger.info("Data Streaming Successful. Check 'etl_capstone_bikesharing.log' for warnings identified.")
        except Exception as e:
            debugger_logger.error("Error Streaming Data!!! ", e)

    @task
    def clean_and_load_parquet(filepath: str):
        import pandas as pd
        from logs.logger import get_general_logger
        

        debugger_logger = get_general_logger()
        LOCAL_PATH = "../data"
        CURRENT_TIME = datetime.now().strftime("%d-%m-%Y")
        try:
            df = pd.read_parquet(filepath)
            df = (df.dropna().reset_index()).drop(columns=["index"])
            output_partition = (
                f"{LOCAL_PATH}/{CURRENT_TIME}_clean_parquet_partitions.parquet"
            )
            output_clean = f"{LOCAL_PATH}/{CURRENT_TIME}_clean_data.parquet"
            df.to_parquet(output_partition, partition_cols="week_of_operation")
            df.to_parquet(output_clean)
            debugger_logger.info("Data Cleaned Successfully!!!.")
            return output_clean
        except Exception as e:
            debugger_logger.error("Error Cleaning Data!!! ", e)

    @task
    def visualize_heatmap(filepath: str):
        import os
        import pandas as pd
        import plotly_express as px
        from logs.logger import get_general_logger

        debugger_logger = get_general_logger()
        try:
            df = pd.read_parquet(filepath)

            fig = px.density_map(
                df,
                lat="start_lat",
                lon="start_lng",
                radius=5,
                center={"lat": df["start_lat"].mean(), "lon": df["start_lng"].mean()},
                zoom=11,
                map_style="carto-positron",
                title="Bikeshare Start Location Heatmap",
            )
            output_loc = "../pictures"
            fig.write_html(os.path.join(output_loc, "heatmap.html"))
            debugger_logger.info("Bikesharing Heatmap Creation Successful!!!")
        except Exception as e:
            debugger_logger.error("Error Creating Heatmap Visualization!!!", e)
        
    @task
    def db_loader(file):
        """
        Load cleaned Parquet data into the Postgres table 'bikeshare_data'.
        """
        import pandas as pd
        from sqlalchemy import create_engine
        from airflow.sdk import Variable
        from logs.logger import get_general_logger

        DATABASE_URL = Variable.get("DATABASE_URL")
        debugger_logger = get_general_logger()

        try:
            df = pd.read_parquet(file)

            engine = create_engine(DATABASE_URL)

            df.to_sql(
                name="bikeshare_data",
                con=engine,
                if_exists="replace",
                index=False
            )
            debugger_logger.info("Data successfully loaded into Postgres DB")
            return True
        except Exception as e:
            debugger_logger.error(f"An error occurred in db loading: {e}")

    file = extract_from_url()
    transform_file = transform_df()
    stream_and_log = stream_logs(transform_file)
    clean_and_load = clean_and_load_parquet(transform_file)
    vis_heatmap = visualize_heatmap(clean_and_load)
    load_df_into_db = db_loader()

    transform_file >> stream_and_log
    transform_file >> clean_and_load
    clean_and_load >> vis_heatmap
    clean_and_load >> load_df_into_db

bikesharing_etl_dag = bikesharing_etl()
