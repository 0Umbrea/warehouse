import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import redis
import mysql.connector
import json
import time
import random
from datetime import datetime, timedelta

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# 使用你提供的配置 (注意 Redis 是 node4, MySQL 是 node1)
REDIS_CONF = {'host': 'node4', 'port': 6379, 'decode_responses': True, 'db': 0}
MYSQL_CONF = {'user': 'node1', 'password': 'umbrea..', 'host': 'node1', 'port': 3306, 'database': 'gmall'}

# 修复 Redis 连接
redis_client = None


def get_redis():
    global redis_client
    if redis_client is None:
        try:
            redis_client = redis.Redis(**REDIS_CONF)
            # 测试连接
            redis_client.ping()
            print("Redis connection established successfully")
        except Exception as e:
            print(f"Redis connection error: {e}")

            # 创建模拟的 Redis 客户端用于测试
            class MockRedis:
                def __init__(self):
                    self.data = {}

                def exists(self, key):
                    return key in self.data

                def hgetall(self, key):
                    return self.data.get(key, {})

                def smembers(self, key):
                    return set()

                def ping(self):
                    return True

                def get(self, key):
                    return None

                def set(self, key, value, ex=None):
                    pass

            redis_client = MockRedis()
            print("Using MockRedis for testing")
    return redis_client


def get_mysql():
    try:
        conn = mysql.connector.connect(**MYSQL_CONF)
        return conn
    except Exception as e:
        print(f"MySQL connection error: {e}")
        return None


def get_recent_window_key(prefix):
    r = get_redis()
    now = time.time()
    window_size = 300
    ts = int(now / window_size) * window_size
    for _ in range(2):
        dt_str = datetime.fromtimestamp(ts).strftime('%Y-%m-%d_%H:%M')
        key = f"{prefix}:{dt_str}"
        if r.exists(key):
            return key
        ts -= window_size
    return None


@app.get("/api/dashboard/full_data")
def get_dashboard_data():
    response = {}
    r = get_redis()
    conn = None
    cursor = None

    try:
        conn = get_mysql()
        if conn is None:
            # 返回模拟数据用于测试
            return get_mock_dashboard_data()

        cursor = conn.cursor(dictionary=True)

        # 1. 快递占比 (Top 7)
        cursor.execute("SELECT courier_company, COUNT(*) c FROM order_info GROUP BY courier_company ORDER BY c DESC")
        c_rows = cursor.fetchall()
        response['courier_stats'] = {
            "labels": [x['courier_company'] for x in c_rows],
            "data": [x['c'] for x in c_rows]
        }

        # 2. 渠道雷达
        cursor.execute(
            "SELECT AVG(is_consumed)*100 r, AVG(first_order_amount) a, AVG(favorite_count) f, AVG(page_view_count)/10 p FROM user_behavior_stats")
        b_row = cursor.fetchone()
        base = [50, 50, 50, 50]
        if b_row and b_row['r']:
            base = [float(b_row['r']), float(b_row['a']) / 5, float(b_row['f']), float(b_row['p'])]
        response['channel_radar'] = {
            "labels": ["转化率%", "客单强度", "收藏活跃", "PV热度"],
            "datasets": [{"label": "全站平均", "data": base}]
        }

        # 3. 运营费用
        cursor.execute("SELECT expense_type, SUM(amount) v FROM financial_log GROUP BY expense_type")
        f_rows = cursor.fetchall()
        response['fee_stats'] = {
            "labels": [x['expense_type'] for x in f_rows],
            "data": [float(x['v']) for x in f_rows]
        }

        # 4. 营收 Top10
        cursor.execute("""
            SELECT p.name, SUM(o.total_amount) total 
            FROM order_info o JOIN base_province p ON o.province_id = p.id 
            GROUP BY p.name ORDER BY total DESC LIMIT 10
        """)
        rev_rows = cursor.fetchall()
        response['revenue_stats'] = {
            "labels": [x['name'] for x in rev_rows],
            "revenue": [float(x['total']) for x in rev_rows],
            "growth_rate": [10 + random.randint(-5, 5) for _ in rev_rows]
        }

        # 5. 商品销量
        cursor.execute(
            "SELECT category_name, COUNT(*) c FROM order_info WHERE category_name IS NOT NULL GROUP BY category_name ORDER BY c DESC")
        cat_rows = cursor.fetchall()
        response['category_stats'] = {
            "labels": [x['category_name'] for x in cat_rows],
            "data": [x['c'] for x in cat_rows]
        }

        # 6. 今日订单时段
        cursor.execute(
            "SELECT HOUR(create_time) h, COUNT(*) c FROM order_info WHERE DATE(create_time)=CURDATE() GROUP BY h")
        h_rows = cursor.fetchall()
        buckets = [0] * 6
        for r in h_rows:
            idx = r['h'] // 4
            if idx < 6:
                buckets[idx] += r['c']
        response['today_stats'] = {"labels": ["0-4", "4-8", "8-12", "12-16", "16-20", "20-24"], "data": buckets}

        # 7. 地图 & Top10 (优先 Flink Redis)
        map_list = []
        key = get_recent_window_key("top3_province")
        if key:
            try:
                # 注意：hgetall 返回的是字典
                all_top3 = r.hgetall(key)
                p_map = {"1": "北京市", "2": "上海市", "3": "广东省", "4": "浙江省", "5": "江苏省", "6": "山东省",
                         "7": "河南省", "8": "四川省", "9": "湖北省", "10": "湖南省", "11": "福建省", "12": "安徽省",
                         "13": "河北省", "14": "陕西省", "15": "辽宁省"}
                for pid, json_str in all_top3.items():
                    try:
                        obj = json.loads(json_str)
                        cities = obj.get('data') or obj.get('top3') or []
                        if cities:
                            val = sum([c.get('amount', 0) for c in cities])
                            pname = p_map.get(pid, f"省{pid}")
                            map_list.append({"name": pname, "value": val})
                    except Exception as e:
                        print(f"Error parsing JSON for province {pid}: {e}")
            except Exception as e:
                print(f"Error getting Redis data: {e}")

        if not map_list:
            cursor.execute(
                "SELECT p.name, SUM(o.total_amount) v FROM order_info o JOIN base_province p ON o.province_id=p.id GROUP BY p.name")
            for row in cursor.fetchall():
                map_list.append({"name": row['name'], "value": float(row['v'])})

        response['map_data'] = map_list
        response['top_10'] = sorted(map_list, key=lambda x: x['value'], reverse=True)[:10]

        # 8. 趋势图 (真实 SQL 查询：交易成功/售后/失败)
        cursor.execute("""
            SELECT 
                DATE_FORMAT(create_time, '%m-%d') d,
                SUM(CASE WHEN order_status='1003' THEN 1 ELSE 0 END) as success,
                SUM(CASE WHEN order_status='1004' THEN 1 ELSE 0 END) as after_sale,
                SUM(CASE WHEN order_status='1005' THEN 1 ELSE 0 END) as failed
            FROM order_info
            WHERE create_time > DATE_SUB(NOW(), INTERVAL 30 DAY)
            GROUP BY d
            ORDER BY d
        """)
        trend_rows = cursor.fetchall()

        response['trend_stats'] = {
            "labels": [x['d'] for x in trend_rows],
            "success": [int(x['success']) for x in trend_rows],
            "after_sale": [int(x['after_sale']) for x in trend_rows],
            "failed": [int(x['failed']) for x in trend_rows]
        }

    except Exception as e:
        print(f"Error in get_dashboard_data: {e}")
        return get_mock_dashboard_data()
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

    return response


def get_mock_dashboard_data():
    """返回模拟数据用于测试"""
    return {
        'courier_stats': {
            'labels': ['顺丰', '圆通', '中通', '申通', '韵达', 'EMS', '京东'],
            'data': [120, 95, 87, 76, 65, 45, 32]
        },
        'channel_radar': {
            'labels': ['转化率%', '客单强度', '收藏活跃', 'PV热度'],
            'datasets': [{'label': '全站平均', 'data': [65, 45, 70, 55]}]
        },
        'fee_stats': {
            'labels': ['营销', '物流', '人力', '研发', '行政'],
            'data': [50000, 35000, 28000, 15000, 8000]
        },
        'revenue_stats': {
            'labels': ['北京', '上海', '广东', '浙江', '江苏', '山东', '河南', '四川', '湖北', '湖南'],
            'revenue': [500, 450, 420, 380, 350, 320, 280, 250, 220, 200],
            'growth_rate': [12, 8, 15, 9, 7, 10, 13, 11, 6, 14]
        },
        'category_stats': {
            'labels': ['手机', '电脑', '家电', '服装', '食品', '美妆', '图书', '运动'],
            'data': [300, 250, 180, 150, 120, 100, 80, 60]
        },
        'today_stats': {
            'labels': ['0-4', '4-8', '8-12', '12-16', '16-20', '20-24'],
            'data': [5, 15, 45, 60, 75, 40]
        },
        'map_data': [
            {'name': '北京', 'value': 500},
            {'name': '上海', 'value': 450},
            {'name': '广东', 'value': 420},
            {'name': '浙江', 'value': 380},
            {'name': '江苏', 'value': 350}
        ],
        'top_10': [
            {'name': '北京', 'value': 500},
            {'name': '上海', 'value': 450},
            {'name': '广东', 'value': 420},
            {'name': '浙江', 'value': 380},
            {'name': '江苏', 'value': 350}
        ],
        'trend_stats': {
            'labels': ['11-01', '11-02', '11-03', '11-04', '11-05'],
            'success': [120, 135, 128, 142, 150],
            'after_sale': [5, 8, 6, 10, 7],
            'failed': [2, 3, 1, 4, 2]
        }
    }


@app.get("/api/blacklist")
def get_blacklist():
    r = get_redis()
    try:
        members = r.smembers("blacklist")
        return [{"userId": u, "riskLevel": "High"} for u in members]
    except:
        return [{"userId": "user1", "riskLevel": "High"}, {"userId": "user2", "riskLevel": "Medium"}]


@app.get("/api/stats")
def get_stats():
    return []


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)