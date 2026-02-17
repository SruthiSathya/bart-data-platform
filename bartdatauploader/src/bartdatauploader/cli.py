import click
from .upload_bart_data import upload_bart_daily_exits_data, upload_bart_data

@click.command()
@click.argument("file_path", type=click.Path(exists=True))
def main(file_path):
    """
    Upload a CSV file to the gRPC service.

    FILE_PATH is the path to the CSV file.
    """
    upload_bart_data(file_path)

    upload_bart_daily_exits_data(file_path)

if __name__ == "__main__":
    main()
