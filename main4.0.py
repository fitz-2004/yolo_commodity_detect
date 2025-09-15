#change
import time
import cv2
from ultralytics import YOLO
from utils4 import (
    process_detection_and_check_purchase,
    create_db_pool,
    create_kafka_producer,
    draw_purchase_zone,
    get_product_price,
    send_to_kafka
)
from datetime import datetime, timezone

# --- 配置 ---
MODEL_PATH = 'best_combination_4.pt'
CAMERA_INDEX = 0
CONFIDENCE_THRESHOLD = 0.7
USER = "yuanzhuo SHEN"

# --- 数据库配置 ---
DB_HOST = "localhost"
DB_USER = "Fitz"
DB_PASS = "your_strong_password"
DB_NAME = "ai_cashier_db"

# --- Kafka 配置 ---
KAFKA_BROKERS = ['localhost:9092']
KAFKA_DETECTION_TOPIC = 'product_detections'
KAFKA_PURCHASE_TOPIC = 'product_purchases'

# --- 购买区 ---
PURCHASE_ZONE = [100, 100, 1200, 800]

# 每 N 帧发送一次 Kafka
BATCH_FRAME_COUNT = 50

def main():
    # 初始化数据库连接池和 Kafka
    create_db_pool(DB_HOST, DB_USER, DB_PASS, DB_NAME, pool_size=10)
    create_kafka_producer(KAFKA_BROKERS)

    # 加载 YOLO 模型
    try:
        model = YOLO(MODEL_PATH)
        class_names = model.names
        print("模型加载成功！类别字典：", class_names)
    except Exception as e:
        print(f"错误：无法加载模型: {e}")
        return

    cap = cv2.VideoCapture(CAMERA_INDEX)
    if not cap.isOpened():
        print(f"错误：无法打开索引为 {CAMERA_INDEX} 的摄像头。")
        return

    print("摄像头已启动，按 'q' 键退出。")

    frame_counter = 0
    batch_products = set()

    while True:
        ret, frame = cap.read()
        if not ret:
            print("无法读取摄像头帧，退出。")
            break

        # 绘制购买区
        draw_purchase_zone(frame, PURCHASE_ZONE)

        # YOLO 推理
        t_infer_start = time.perf_counter()
        results = model.predict(frame, conf=CONFIDENCE_THRESHOLD, verbose=False)
        t_infer_end = time.perf_counter()

        # 处理本帧检测结果，返回商品名称列表
        detected_products = process_detection_and_check_purchase(frame, results, class_names)

        # 收集本帧商品
        batch_products.update(detected_products)
        frame_counter += 1

        # 每 BATCH_FRAME_COUNT 帧发送一次 Kafka 消息
        if frame_counter >= BATCH_FRAME_COUNT:
            if batch_products:
                total_price = sum(get_product_price(p) or 0 for p in batch_products) #摆放完成后，一次性查询数据库
                purchase_message = {
                    "type": "purchase",
                    "user": USER,
                    "product_name": tuple(batch_products),
                    "total_price": round(total_price, 2),
                    "purchase_time": datetime.now(timezone.utc)
                }
                send_to_kafka(KAFKA_PURCHASE_TOPIC, key="batch_purchase", value=purchase_message)
                print(f"🛒 Batch Purchase: {batch_products}, Total Price: {total_price:.2f}")
            frame_counter = 0
            batch_products.clear()

        cv2.imshow("YOLOv8 Purchase Detection", frame)
        if cv2.waitKey(1) & 0xFF == ord('q'):
            break

    cap.release()
    cv2.destroyAllWindows()
    if 'kafka_producer' in globals() and globals()['kafka_producer']:
        globals()['kafka_producer'].flush()
    print("程序已退出。")

if __name__ == "__main__":
    main()
