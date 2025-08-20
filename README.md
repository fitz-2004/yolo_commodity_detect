# YOLOv8 实时购买检测系统

该项目利用 **YOLOv8** 模型、MySQL 数据库和 Kafka 消息队列，实现从摄像头实时检测商品、计算价格并批量发送购买信息。

## 功能概述
- **实时检测**：通过摄像头捕获画面并使用 YOLOv8 模型识别商品。
- **购买区监控**：在画面中绘制购买区（Purchase Zone），检测进入该区域的商品。
- **数据库价格查询**：通过 MySQL 连接池高效查询商品价格。
- **批量发送**：每固定帧数将已检测到的商品作为一次购买事件发送到 Kafka。
- **冷却机制**：对同一商品设置检测冷却时间，避免重复计数。

## 文件说明
- `main.py`：主程序入口，负责初始化模型、摄像头、数据库、Kafka，并循环进行检测。
- `utils4.py`：工具模块，包括：
  - 数据库连接池管理
  - Kafka 生产者管理
  - 商品价格查询
  - 购买区绘制
  - 检测结果处理与冷却逻辑

## 运行环境
- Python 3.8+
- 依赖库：
  ```bash
  pip install ultralytics opencv-python mysql-connector-python kafka-python
# yolo_commodity_detect
# yolo_commodity_detect
# yolo_commodity_detect
# yolo_commodity_detect
