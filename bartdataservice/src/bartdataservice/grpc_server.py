from cassandra.cluster import Cluster
from concurrent import futures
import grpc
from shared.shared import bart_station_pb2
from shared.shared import bart_station_pb2_grpc

# Connect to Cassandra
cluster = Cluster(['127.0.0.1'], port=9042)
session = cluster.connect()

# Create keyspace and table if they don’t exist
session.execute("""
CREATE KEYSPACE IF NOT EXISTS bart
WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1}
""")
session.set_keyspace('bart')

session.execute("""
CREATE TABLE IF NOT EXISTS stations (
    station_code text PRIMARY KEY,
    station_name text
)
""")

class BartDataService(bart_station_pb2_grpc.BartStationServiceServicer):
    def __init__(self, session):
        self.session = session

    def UploadStationData(self, request, context):
        # Save to Cassandra
        self.session.execute(
            "INSERT INTO stations (station_code, station_name) VALUES (%s, %s)",
            (request.station_code, request.station_name)
        )
        print(f"Saved: {request.station_code} - {request.station_name}")
        return bart_station_pb2.BartStationUploadResponse(
            success=True,
            message=f"Uploaded {request.station_code}"
        )

    def ListStations(self, request, context):
        rows = self.session.execute("SELECT station_code, station_name FROM stations")
        return bart_station_pb2.StationList(
            stations=[
                bart_station_pb2.BartStationUploadResponse(
                    success=True,
                    message=f"{row.station_code} - {row.station_name}"
                )
                for row in rows
            ]
        )


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    bart_station_pb2_grpc.add_BartStationServiceServicer_to_server(
        BartDataService(session), server
    )
    server.add_insecure_port("[::]:50051")
    server.start()
    print("gRPC server running on port 50051...")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()

