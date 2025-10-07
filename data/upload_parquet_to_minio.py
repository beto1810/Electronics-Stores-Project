#!/usr/bin/env python3
"""
Upload Parquet files to MinIO with date-based partitioning using MinIO Python client.
This script uploads the historical Parquet files to MinIO with proper folder structure.
"""

import os
import shutil
from pathlib import Path
from minio import Minio
from minio.error import S3Error
import pandas as pd
from datetime import datetime

def create_minio_client():
    """Create MinIO client."""
    return Minio(
        "localhost:9000",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False
    )

def create_date_partitioned_structure():
    """Create date-partitioned folder structure for the data."""
    print("Creating date-partitioned structure...")

    # Read the data to get date information
    df_orders = pd.read_csv("data/historical_orders.csv")
    df_order_items = pd.read_csv("data/historical_order_items.csv")

    # Parse dates
    df_orders['order_date_parsed'] = pd.to_datetime(df_orders['order_date'])
    df_orders['year'] = df_orders['order_date_parsed'].dt.year
    df_orders['month'] = df_orders['order_date_parsed'].dt.month
    df_orders['day'] = df_orders['order_date_parsed'].dt.day

    # Get unique date partitions
    date_partitions = df_orders[['year', 'month', 'day']].drop_duplicates().sort_values(['year', 'month', 'day'])
    print(f"Found {len(date_partitions)} unique date partitions")

    # Create partitioned data for orders
    orders_partitioned = []
    for _, row in date_partitions.iterrows():
        year, month, day = row['year'], row['month'], row['day']
        partition_data = df_orders[
            (df_orders['year'] == year) &
            (df_orders['month'] == month) &
            (df_orders['day'] == day)
        ]

        if not partition_data.empty:
            # Save to partitioned folder structure
            partition_path = f"data/partitioned/orders/historical_orders/year={year}/month={month:02d}/day={day:02d}/"
            os.makedirs(partition_path, exist_ok=True)

            # Save as Parquet
            partition_data.to_parquet(f"{partition_path}/orders.parquet", index=False)
            orders_partitioned.append((year, month, day, f"{partition_path}/orders.parquet"))
            print(f"Created partition: year={year}, month={month:02d}, day={day:02d} - {len(partition_data)} orders")

    # Create partitioned data for order items
    order_items_partitioned = []
    for _, row in date_partitions.iterrows():
        year, month, day = row['year'], row['month'], row['day']

        # Get order IDs for this date partition
        order_ids = df_orders[
            (df_orders['year'] == year) &
            (df_orders['month'] == month) &
            (df_orders['day'] == day)
        ]['order_id'].tolist()

        if order_ids:
            # Filter order items for this date
            partition_data = df_order_items[df_order_items['order_id'].isin(order_ids)]

            if not partition_data.empty:
                # Save to partitioned folder structure
                partition_path = f"data/partitioned/order_items/historical_order_items/year={year}/month={month:02d}/day={day:02d}/"
                os.makedirs(partition_path, exist_ok=True)

                # Save as Parquet
                partition_data.to_parquet(f"{partition_path}/order_items.parquet", index=False)
                order_items_partitioned.append((year, month, day, f"{partition_path}/order_items.parquet"))
                print(f"Created partition: year={year}, month={month:02d}, day={day:02d} - {len(partition_data)} order items")

    return orders_partitioned, order_items_partitioned

def upload_to_minio(orders_partitioned, order_items_partitioned):
    """Upload partitioned data to MinIO."""
    print("Uploading to MinIO...")

    client = create_minio_client()

    # Ensure bucket exists
    bucket_name = "electrical-warehouse"
    try:
        if not client.bucket_exists(bucket_name):
            client.make_bucket(bucket_name)
            print(f"Created bucket: {bucket_name}")
    except S3Error as e:
        print(f"Error creating bucket: {e}")
        return

    # Upload orders
    print("Uploading orders...")
    for year, month, day, file_path in orders_partitioned:
        object_name = f"bronze/orders/historical_orders/year={year}/month={month:02d}/day={day:02d}/orders.parquet"

        try:
            client.fput_object(bucket_name, object_name, file_path)
            print(f"✓ Uploaded: {object_name}")
        except S3Error as e:
            print(f"Error uploading {object_name}: {e}")

    # Upload order items
    print("Uploading order items...")
    for year, month, day, file_path in order_items_partitioned:
        object_name = f"bronze/order_items/historical_order_items/year={year}/month={month:02d}/day={day:02d}/order_items.parquet"

        try:
            client.fput_object(bucket_name, object_name, file_path)
            print(f"✓ Uploaded: {object_name}")
        except S3Error as e:
            print(f"Error uploading {object_name}: {e}")

def verify_upload():
    """Verify the uploaded data in MinIO."""
    print("\nVerifying upload...")

    client = create_minio_client()
    bucket_name = "electrical-warehouse"

    try:
        # List objects in bronze layer
        objects = client.list_objects(bucket_name, prefix="bronze/", recursive=True)

        orders_count = 0
        order_items_count = 0

        for obj in objects:
            if "historical_orders" in obj.object_name:
                orders_count += 1
            elif "historical_order_items" in obj.object_name:
                order_items_count += 1

        print(f"✓ Found {orders_count} order partitions")
        print(f"✓ Found {order_items_count} order item partitions")

        # Show some examples
        print("\nSample uploaded objects:")
        sample_objects = list(client.list_objects(bucket_name, prefix="bronze/", recursive=True))
        for i, obj in enumerate(sample_objects[:10]):  # Show first 10
            print(f"  {obj.object_name}")
        if len(sample_objects) > 10:
            print(f"  ... and {len(sample_objects) - 10} more")

    except S3Error as e:
        print(f"Error verifying upload: {e}")

def cleanup_temp_files():
    """Clean up temporary partitioned files."""
    print("Cleaning up temporary files...")
    if os.path.exists("data/partitioned"):
        shutil.rmtree("data/partitioned")
        print("✓ Cleaned up temporary files")

def main():
    """Main function to upload historical data to MinIO with date partitioning."""
    print("Starting historical data upload to MinIO with date partitioning...")

    try:
        # Create partitioned structure
        orders_partitioned, order_items_partitioned = create_date_partitioned_structure()

        # Upload to MinIO
        upload_to_minio(orders_partitioned, order_items_partitioned)

        # Verify upload
        verify_upload()

        print("\n✓ All historical data uploaded successfully to MinIO with date partitioning!")
        print("Data is now available in:")
        print("- s3://electrical-warehouse/bronze/historical_orders/")
        print("- s3://electrical-warehouse/bronze/historical_order_items/")

    except Exception as e:
        print(f"Error during upload: {e}")
        raise
    finally:
        # Clean up temporary files
        cleanup_temp_files()

if __name__ == "__main__":
    main()
