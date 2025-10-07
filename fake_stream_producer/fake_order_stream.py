import json
import time
import random
import uuid
from datetime import datetime
from unicodedata import category
from faker import Faker
from confluent_kafka import Producer
from config.app_config import load_config
from db.get_db_connection import get_db_connection
import logging


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

faker = Faker()

# Track order counters per date
order_counters = {}


RATE_PER_SEC = 50
BATCH = 100

def list_products():
    db_config = load_config('postgresql')
    conn = get_db_connection(db_config)
    try:
        with conn.cursor() as curr:
            curr.execute("""
                    SELECT product_id,category_id,price
                    FROM products
            """)
            product_detail = curr.fetchall()
            logger.info("Fetch successfully product details")
    except Exception as e :
            logger.info("Fetch unsuccessfully product details")

    return product_detail

product_detail = list_products()


product_id = [product_id for product_id,_,_ in product_detail]

product_to_category = {product_id: category_id for product_id, category_id, price in product_detail}
product_to_price = {product_id: price for product_id, category_id, price in product_detail}


def order_items(order_id: str):
    "Pick random items and random quantity basing weight of category"

    quantity_item = random.choices([1,2,3], weights= [0.9,0.25,0.25])[0]

    order = []

    for i in range(1,quantity_item +1):
        product= random.choice(product_id)
        product_quantity = random.choices([1,2,3], weights= [0.95,0.05,0.05])[0]
        category = product_to_category[product]
        price = product_to_price[product]

        order_item_id = f"{order_id}-{i}"

        order.append({
            "order_item_id": order_item_id,
            "product_id" : product,
            "category_id" : category,
            "quantity" : product_quantity,
            "price": float(price)
        })
    return order


def generate_fake_data():
    order_date = faker.date_time_this_month()
    date_str = order_date.strftime("%Y%m%d")

    # Increment or reset counter for this date
    if date_str not in order_counters:
        order_counters[date_str] = 1
    else:
        order_counters[date_str] += 1

    seq_num = order_counters[date_str]

    # Generate unique order ID with timestamp and random component to prevent duplicates
    # This ensures uniqueness even when the stream is restarted
    timestamp_ms = int(datetime.now().timestamp() * 1000)
    random_suffix = str(uuid.uuid4())[:8]  # First 8 characters of UUID
    order_id = f"ORD{date_str}-{seq_num}-{timestamp_ms}-{random_suffix}"
    order_detail = order_items(order_id)
    total_amount = sum(item["price"] * item["quantity"] for item in order_detail)

    return {
        "order_id": order_id,
        "user_id": random.randint(1, 1000000),
        "order_detail" : order_detail,
        "store_id": random.randint(1, 1000),
        "total_amount": total_amount,
        "created_at" : order_date
    }

orders_topic = "orders_stream"
order_items_topic = "order_items_stream"

order_minio_topic = "order_minio_stream"
order_item_minio_topic = "order_item_minio_stream"


def delivery_report(err, msg):
    if err:
        print("Delivery failed:", err)
    else:
       print("Delivered to", msg.topic(), msg.partition(), msg.offset())

def producer_stream():
    producer = Producer({"bootstrap.servers": "localhost:9094"})
    interval = 1 / RATE_PER_SEC
    batch_count = 0
    batch_start_time = time.time()
    try:
        while True:
            try:
                for _ in range(BATCH):
                    batch_count += 1
                    message = generate_fake_data()

                    orders_message = {
                        "schema": {
                            "type": "struct",
                            "fields": [
                                {"field": "order_id", "type": "string"},
                                {"field": "user_id", "type": "int32"},
                                {"field": "store_id", "type": "int32"},
                                {"field": "total_amount", "type": "float"},
                                {"field": "order_date", "type": "int64", "logicalType": "timestamp-millis"}
                            ],
                            "optional": False,
                            "name": "orders"
                        },
                        "payload": {
                            "order_id": message["order_id"],
                            "user_id": message["user_id"],
                            "store_id": message["store_id"],
                            "total_amount": message["total_amount"],
                            "order_date": int(message["created_at"].timestamp() * 1000)
                        }
                        }


                    producer.produce(orders_topic, json.dumps(orders_message,default=str),callback=delivery_report)
                    producer.produce(order_minio_topic, json.dumps(orders_message,default=str),callback=delivery_report)
                    for item in message["order_detail"]:

                        order_item_message = {
                                "schema": {
                                    "type": "struct",
                                    "fields": [
                                        {"field": "order_item_id", "type": "string"},
                                        {"field": "order_id", "type": "string"},
                                        {"field": "product_id", "type": "int32"},
                                        {"field": "quantity", "type": "int32"},
                                        {"field": "price", "type": "float"}
                                    ],
                                    "optional": False,
                                    "name": "order_items"
                                },
                                "payload": {
                                    "order_item_id": item["order_item_id"],
                                    "order_id": message["order_id"],
                                    "product_id": item["product_id"],
                                    "quantity": item["quantity"],
                                    "price": item["price"]
                                }
                            }

                        producer.produce(order_items_topic, json.dumps(order_item_message,default=str),callback=delivery_report)
                        producer.produce(order_item_minio_topic, json.dumps(order_item_message,default=str),callback=delivery_report)

                elapsed = time.time() - batch_start_time
                sleep_time = max(0, interval * batch_count - elapsed)
                time.sleep(sleep_time)
                producer.flush()
                time.sleep(1)

            except Exception as e:
                logger.error("Failed to produce message: %s", e)
                time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Stopping producer...")
    finally:
        producer.flush()
        logger.info("Kafka Producer closed.")


producer_stream()

