#!/usr/bin/env python3
"""
Convert historical CSV files to Parquet format.
This script converts historical_order_items.csv and historical_orders.csv to Parquet files.
"""

import pandas as pd
import os
from pathlib import Path

def convert_csv_to_parquet():
    """Convert CSV files to Parquet format."""

    # Define file paths
    data_dir = Path("data")
    order_items_csv = data_dir / "historical_order_items.csv"
    orders_csv = data_dir / "historical_orders.csv"

    # Output Parquet file paths
    order_items_parquet = data_dir / "historical_order_items.parquet"
    orders_parquet = data_dir / "historical_orders.parquet"

    print("Starting CSV to Parquet conversion...")

    try:
        # Convert historical_order_items.csv to Parquet
        print(f"Converting {order_items_csv} to Parquet...")
        df_order_items = pd.read_csv(order_items_csv)
        print(f"Loaded {len(df_order_items)} rows from historical_order_items.csv")

        # Optimize data types for better compression
        df_order_items['quantity'] = df_order_items['quantity'].astype('int32')
        df_order_items['price'] = df_order_items['price'].astype('float32')

        df_order_items.to_parquet(order_items_parquet, index=False, compression='snappy')
        print(f"✓ Successfully converted to {order_items_parquet}")

        # Convert historical_orders.csv to Parquet
        print(f"Converting {orders_csv} to Parquet...")
        df_orders = pd.read_csv(orders_csv)
        print(f"Loaded {len(df_orders)} rows from historical_orders.csv")

        # Optimize data types for better compression
        df_orders['user_id'] = df_orders['user_id'].astype('int32')
        df_orders['store_id'] = df_orders['store_id'].astype('int32')
        df_orders['total_amount'] = df_orders['total_amount'].astype('float32')
        df_orders['order_date'] = pd.to_datetime(df_orders['order_date'])

        df_orders.to_parquet(orders_parquet, index=False, compression='snappy')
        print(f"✓ Successfully converted to {orders_parquet}")

        # Display file size comparison
        print("\nFile size comparison:")
        print(f"historical_order_items.csv: {order_items_csv.stat().st_size / (1024*1024):.2f} MB")
        print(f"historical_order_items.parquet: {order_items_parquet.stat().st_size / (1024*1024):.2f} MB")
        print(f"historical_orders.csv: {orders_csv.stat().st_size / (1024*1024):.2f} MB")
        print(f"historical_orders.parquet: {orders_parquet.stat().st_size / (1024*1024):.2f} MB")

        print("\n✓ Conversion completed successfully!")

    except FileNotFoundError as e:
        print(f"Error: File not found - {e}")
    except Exception as e:
        print(f"Error during conversion: {e}")

if __name__ == "__main__":
    convert_csv_to_parquet()
