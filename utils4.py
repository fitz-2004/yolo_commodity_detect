import cv2
import mysql.connector
from mysql.connector import Error, pooling
from kafka import KafkaProducer
import json
from datetime import datetime, timezone
import time

# --- 模块 1: 数据库连接池与Kafka连接 ---
db_pool = None
kafka_producer = None

def create_db_pool(host_name, user_name, user_password, db_name, pool_name="mypool", pool_size=5):
    global db_pool
    try:
        db_pool = pooling.MySQLConnectionPool(
            pool_name=pool_name,
            pool_size=pool_size,
            pool_reset_session=True,
            host=host_name,
            user=user_name,
            password=user_password,
            database=db_name
        )
        print(f"✅ MySQL连接池 '{pool_name}' 创建成功（大小: {pool_size}）")
    except Error as e:
        print(f"❌ 创建连接池失败: {e}")
        db_pool = None

def get_db_connection():
    global db_pool
    if db_pool is None:
        print("⚠️ 数据库连接池未创建")
        return None
    try:
        return db_pool.get_connection()  # 得到连接池中的连接
    except Error as e:
        print(f"❌ 从连接池获取连接失败: {e}")
        return None

def create_kafka_producer(bootstrap_servers):
    global kafka_producer
    try:
        kafka_producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            request_timeout_ms=5000,
            retries=3
        )
        print("✅ Kafka Producer 创建成功！")
    except Exception as e:
        print(f"❌ Kafka Producer 创建失败: {e}")
        kafka_producer = None

def send_to_kafka(topic, value, key=None):
    if kafka_producer is None:
        return
    try:
        kafka_producer.send(topic, key=key, value=value)
    except Exception as e:
        print(f"发送到 Kafka Topic '{topic}' 失败: {e}")

def get_product_price(class_name):
    conn = get_db_connection()
    if conn is None:
        return 'DB Err'
    cursor = conn.cursor()
    price = 'N/A'
    try:
        cursor.execute("SELECT price FROM products WHERE name = %s", (class_name.lower(),))
        result = cursor.fetchone()
        if result:
            price = float(result[0])
    except Error as e:
        print(f"查询失败: {e}")
        price = 'Query Err'
    finally:
        cursor.close()
        conn.close()  # 归还给连接池
    return price

# --- 模块 2: 核心处理与绘图 ---
def draw_purchase_zone(frame, zone):
    x1, y1, x2, y2 = zone
    overlay = frame.copy()
    cv2.rectangle(overlay, (x1, y1), (x2, y2), (255, 100, 0), cv2.FILLED)
    alpha = 0.2
    frame = cv2.addWeighted(overlay, alpha, frame, 1 - alpha, 0)
    cv2.putText(frame, "Purchase Zone", (x1 + 5, y1 + 20), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 255, 255), 2)
    return frame

def is_in_zone(box, zone, frame_width, frame_height, area_threshold=0.5):
    x1, y1, x2, y2 = map(int, box.xyxy[0])
    zone_x1, zone_y1, zone_x2, zone_y2 = zone
    # Calculate intersection coordinates
    x_left = max(x1, zone_x1)
    y_top = max(y1, zone_y1)
    x_right = min(x2, zone_x2)
    y_bottom = min(y2, zone_y2)
    if x_right < x_left or y_bottom < y_top:
        return False  # No intersection
    # Calculate areas
    intersection_area = (x_right - x_left) * (y_bottom - y_top)
    box_area = (x2 - x1) * (y2 - y1)
    # Check if a significant portion of the box is within the zone
    return intersection_area / box_area >= area_threshold

purchase_cooldown = {}
COOLDOWN_SECONDS = 10
USER = "yuanzhuo shen"

from datetime import datetime
import time

purchase_cooldown = {}
COOLDOWN_SECONDS = 10  # 每个产品的冷却时间
USER = "yuanzhuo shen"

def process_detection_and_check_purchase(frame, results, class_names):
    """
    处理 YOLO 检测结果，只返回产品名称列表，不涉及 Kafka 或购买区逻辑
    """
    global purchase_cooldown
    frame_height, frame_width, _ = frame.shape
    detected_products = []

    for result in results:
        for box in result.boxes:
            x1, y1, x2, y2 = map(int, box.xyxy[0])
            conf = float(box.conf[0])
            cls_id = int(box.cls[0])
            class_name = class_names[cls_id]

            # Cooldown 检查
            current_time = datetime.now().timestamp()
            last_time = purchase_cooldown.get(class_name, 0)
            if current_time - last_time > COOLDOWN_SECONDS:
                detected_products.append(class_name)
                purchase_cooldown[class_name] = current_time

                # 可选：在帧上画框，仅作为可视化
            label_color = (0, 0, 255)
            label_text = f"{class_name} [PURCHASING]"

            cv2.rectangle(frame, (x1, y1), (x2, y2), label_color, 2)
            (label_width, label_height), baseline = cv2.getTextSize(label_text, cv2.FONT_HERSHEY_SIMPLEX, 0.5, 1)
            label_bg_y1 = y1 - label_height - baseline
            if label_bg_y1 < 0:
                label_bg_y1 = y1 + baseline
            cv2.rectangle(frame, (x1, label_bg_y1), (x1 + label_width, label_bg_y1 + label_height + baseline), label_color, cv2.FILLED)
            cv2.putText(frame, label_text, (x1, label_bg_y1 + label_height), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 0, 0), 1)

    return detected_products


