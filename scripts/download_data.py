import sys
from pathlib import Path
from datetime import datetime
from urllib.request import urlretrieve

# Receive processing month
month = sys.argv[1]

# Validate month
datetime.strptime(month, "%Y-%m")

# Define file name and URL
file_name = f"yellow_tripdata_{month}.parquet"

url = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    + file_name
)

# Define raw data directory
project_dir = Path(__file__).resolve().parent.parent

raw_dir = project_dir / "data" / "raw"

raw_dir.mkdir(parents=True, exist_ok=True)

file_path = raw_dir / file_name
temp_path = raw_dir / f"{file_name}.part"

print(f"Processing month: {month}")

# Check whether the file already exists
if file_path.exists() and file_path.stat().st_size > 0:

    print("Raw file already exists.")
    print("Skipping download.")

else:

    print(f"Downloading: {url}")

    try:
        # Download to temporary file
        urlretrieve(url, temp_path)

        # Rename after successful download
        temp_path.replace(file_path)

        print("Download completed successfully.")

    except Exception:
        temp_path.unlink(missing_ok=True)
        raise

# Download report
print(f"File location: {file_path}")
print(f"File size: {file_path.stat().st_size / (1024 ** 2):.2f} MB")