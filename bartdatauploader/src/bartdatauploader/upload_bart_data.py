import grpc
import pandas as pd
import os
import csv

from google.protobuf.timestamp_pb2 import Timestamp
from datetime import datetime
from shared import bart_station_pb2
from shared import bart_station_pb2_grpc


def create_bart_station_client(server_address='localhost:50051'):
    channel = grpc.insecure_channel(server_address)
    stub = bart_station_pb2_grpc.BartStationServiceStub(channel)
    return stub

def upload_csv_via_grpc(file_path, server_address='localhost:50051'):
    print("Uploading all CSV Station Abbreviation Mapping Data")
    channel = grpc.insecure_channel("localhost:50051")
    stub = create_bart_station_client(server_address)

    with open(file_path, newline="") as csvfile:
        reader = csv.DictReader(csvfile)
        for row in reader:
            request = bart_station_pb2.BartStationUploadRequest(
                station_code=row['Two-Letter Station Code'],
                station_name=row['Station Name']
            )
            print(f"Uploading {row['Two-Letter Station Code']} -> {row['Station Name']}")
            response = stub.UploadStationData(request)
            print(f"Uploaded {row['Two-Letter Station Code']} -> {row['Station Name']}: "
              f"success={response.success}, message='{response.message}'")

    print("Uploaded all CSV Station Abbreviation Mapping Data")

def upload_bart_data(filename):
    abs_path = os.path.abspath(filename)
    try:
        df = pd.read_csv(abs_path)
        print("First 5 rows:")
        print(df.head(5))
    except Exception as e:
        print(f"Error reading CSV: {e}")
        return

    print(f"Making gRPC call with {filename}")
    upload_csv_via_grpc(abs_path)
    print("Uploaded Bart Data to bart data service!")

def to_proto_timestamp(dt_string, fmt="%Y/%m/%d %I:%M:%S %p"):
    if not dt_string:
        return None

    dt = datetime.strptime(dt_string, fmt)
    ts = Timestamp()
    ts.FromDatetime(dt)
    return ts

def upload_bart_daily_exits_data_via_grpc(filename, server_address='localhost:50051'):
    '''
    Parse CSV
    Build map<string, int32>
    Convert timestamps properly
    Send batch request
    '''
    stub = create_bart_station_client(server_address)

    records = []

    with open(filename, newline="") as csvfile:
        reader = csv.DictReader(csvfile)

        for row in reader:
            station_exits = {}

            # Columns that are NOT station codes
            metadata_columns = {
                "FY", "Qtr", "Month", "Day of the Week", "Date",
                "Total", "data_as_of", "data_loaded_at"
            }

            # Build dynamic station map
            for key, value in row.items():
                if key not in metadata_columns:
                    if value and value.strip() != "":
                        try:
                            station_exits[key] = int(value)
                        except ValueError:
                            continue

            # Convert timestamps
            data_as_of_ts = to_proto_timestamp(row.get("data_as_of"))
            data_loaded_ts = to_proto_timestamp(row.get("data_loaded_at"))

            request = bart_station_pb2.DailyExitsRequest(
                fiscal_year=row.get("FY", ""),
                quarter=row.get("Qtr", ""),
                month=row.get("Month", ""),
                day_type=row.get("Day of the Week", ""),
                date=row.get("Date", ""),
                station_exits=station_exits,
                total=int(row["Total"]) if row.get("Total") else 0,
                data_as_of=data_as_of_ts,
                data_loaded_at=data_loaded_ts
            )

            records.append(request)

    if not records:
        print("No records found to upload.")
        return

    batch_request = bart_station_pb2.DailyExitsBatchRequest(
        records=records
    )

    print(f"Uploading {len(records)} daily exit records...")

    response = stub.UploadBartStationDailyExitsRequest(batch_request)

    print(f"Upload complete: success={response.success}, message='{response.message}'")



def upload_bart_daily_exits_data(filename):
    abs_path = os.path.abspath(filename)
    try:
        df = pd.read_csv(abs_path)
        print("First 5 rows:")
        print(df.head(5))
    except Exception as e:
        print(f"Error reading CSV: {e}")
        return    
    print(f"Making gRPC call with {filename} to upload bart daily exits data")
    upload_bart_daily_exits_data_via_grpc(abs_path)
    print("Uploaded bart daily exists data to bart data service!")

