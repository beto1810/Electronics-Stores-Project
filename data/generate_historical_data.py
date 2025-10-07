import csv
import random
import uuid
from datetime import datetime, timedelta
from faker import Faker
import pandas as pd
from config.app_config import load_config
from db.get_db_connection import get_db_connection
import logging

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

faker = Faker()

def get_products_data():
    """Fetch products from database"""
    db_config = load_config('postgresql')
    conn = get_db_connection(db_config)
    try:
        with conn.cursor() as curr:
            curr.execute("""
                SELECT product_id, category_id, price
                FROM products
            """)
            product_detail = curr.fetchall()
            logger.info("Fetched product details successfully")
            return product_detail
    except Exception as e:
        logger.error(f"Failed to fetch product details: {e}")
        return []
    finally:
        conn.close()

def generate_order_items(order_id, products_data):
    """Generate order items for a given order"""
    quantity_item = random.choices([1, 2, 3], weights=[0.9, 0.25, 0.25])[0]
    order_items = []

    for i in range(1, quantity_item + 1):
        product_id, category_id, price = random.choice(products_data)
        product_quantity = random.choices([1, 2, 3], weights=[0.95, 0.05, 0.05])[0]

        order_item_id = f"{order_id}-{i}"

        order_items.append({
            "order_item_id": order_item_id,
            "order_id": order_id,
            "product_id": product_id,
            "quantity": product_quantity,
            "price": float(price)
        })

    return order_items

def generate_historical_orders(start_date, end_date, num_orders_per_day=50):
    """Generate historical orders and order items from start_date to end_date"""

    # Get products data
    products_data = get_products_data()
    if not products_data:
        logger.error("No products found in database")
        return [], []

    orders = []
    order_items = []
    order_counters = {}

    current_date = start_date
    while current_date <= end_date:
        date_str = current_date.strftime("%Y%m%d")

        # Generate orders for this date
        for _ in range(num_orders_per_day):
            # Increment counter for this date
            if date_str not in order_counters:
                order_counters[date_str] = 1
            else:
                order_counters[date_str] += 1

            seq_num = order_counters[date_str]

            # Generate unique order ID
            timestamp_ms = int(current_date.timestamp() * 1000)
            random_suffix = str(uuid.uuid4())[:8]
            order_id = f"ORD{date_str}-{seq_num}-{timestamp_ms}-{random_suffix}"

            # Generate order items
            items = generate_order_items(order_id, products_data)
            total_amount = sum(item["price"] * item["quantity"] for item in items)

            # Create order record
            order = {
                "order_id": order_id,
                "user_id": random.randint(1, 1000000),
                "store_id": random.randint(1, 1000),
                "order_date": current_date.strftime("%Y-%m-%d"),
                "total_amount": total_amount
            }

            orders.append(order)
            order_items.extend(items)

        current_date += timedelta(days=1)

    return orders, order_items

def save_to_csv(data, filename, fieldnames):
    """Save data to CSV file"""
    with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    logger.info(f"Saved {len(data)} records to {filename}")

def main():
    """Main function to generate historical data"""

    # Define date range: September 2024 to December 2025
    start_date = datetime(2024, 9, 1)
    end_date = datetime(2025, 12, 31)

    # Generate orders and order items
    logger.info(f"Generating historical data from {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")

    orders, order_items = generate_historical_orders(start_date, end_date, num_orders_per_day=50)

    # Define field names for CSV files
    orders_fields = ["order_id", "user_id", "store_id", "order_date", "total_amount"]
    order_items_fields = ["order_item_id", "order_id", "product_id", "quantity", "price"]

    # Save to CSV files
    save_to_csv(orders, "historical_orders.csv", orders_fields)
    save_to_csv(order_items, "historical_order_items.csv", order_items_fields)

    logger.info(f"Generated {len(orders)} orders and {len(order_items)} order items")
    logger.info("Files created: historical_orders.csv, historical_order_items.csv")

if __name__ == "__main__":
    main()
