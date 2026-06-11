import mimetypes
import os
from pathlib import Path

import boto3
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("S3_SECRET_ACCESS_KEY"),
    )


def upload_directory(local_dir, bucket, prefix):
    client = s3_client()
    local_dir = Path(local_dir)
    uploaded = 0

    for path in local_dir.rglob("*"):
        if not path.is_file():
            continue
        if "__pycache__" in path.parts or path.suffix == ".pyc":
            continue

        rel_path = path.relative_to(local_dir).as_posix()
        key = f"{prefix.strip('/')}/{rel_path}"
        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        client.upload_file(
            str(path),
            bucket,
            key,
            ExtraArgs={"ContentType": content_type},
        )
        print(f"Uploaded {path} -> s3://{bucket}/{key}")
        uploaded += 1

    print(f"Uploaded {uploaded} files to s3://{bucket}/{prefix.strip('/')}/")


def required_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Required variable {name} is missing in {BASE_DIR / '.env'}")
    return value


def main():
    required_env("S3_ACCESS_KEY_ID")
    required_env("S3_SECRET_ACCESS_KEY")
    required_env("CLICKHOUSE_HOST")
    required_env("CLICKHOUSE_USER")
    required_env("CLICKHOUSE_PASSWORD")

    bucket = required_env("S3_AIRFLOW_BUCKET")
    prefix = required_env("S3_AIRFLOW_PREFIX")
    local_dir = os.getenv("AIRFLOW_DEPLOY_DIR", str(BASE_DIR / "external_airflow" / "team_kkkk"))
    env_path = BASE_DIR / ".env"
    env_key = f"{prefix.strip('/')}/runtime.env"

    s3_client().upload_file(
        str(env_path),
        bucket,
        env_key,
        ExtraArgs={"ContentType": "text/plain"},
    )
    print(f"Uploaded runtime configuration -> s3://{bucket}/{env_key}")
    upload_directory(local_dir, bucket, prefix)


if __name__ == "__main__":
    main()
