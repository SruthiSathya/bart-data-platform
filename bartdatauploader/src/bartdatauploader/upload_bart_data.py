import grpc
import pandas as pd
import os
import csv

from shared import bart_station_pb2
from shared import bart_station_pb2_grpc

def upload_csv_via_grpc(file_path, server_address='localhost:50051'):
    print("Uploading all CSV Station Abbreviation Mapping Data")
    channel = grpc.insecure_channel("localhost:50051")
    stub = bart_station_pb2_grpc.BartStationServiceStub(channel)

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
