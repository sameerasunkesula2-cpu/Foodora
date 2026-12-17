"""
FOODORA — India's Smart Food Delivery Platform
==============================================
Backend: Python Flask + Boto3 (Amazon DynamoDB & Amazon SNS)
Authentication: Werkzeug Password Hashing + Flask Session + Role-Based Access Control (RBAC)

Features:
- Connects Indian Customers, Restaurant Owners, and Delivery Partners across 10+ cities.
- Stores all prices & totals as integer paise and renders Indian Rupees (₹) everywhere.
- Validates Indian 6-digit PIN codes and structured Indian delivery addresses.
- Uses Amazon DynamoDB for 6 tables (Users, Restaurants, FoodItems, Orders, DeliveryPartners, Notifications).
- Uses Amazon SNS to dispatch real-time order notifications.
- Includes an automatic Local Development Mode (`local_dev_data.json`) when AWS is not configured.
"""

from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
import json
import os
import re
import uuid

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

load_dotenv()

app = Flask(__name__, template_folder="templates")

app.secret_key = os.environ.get("FLASK_SECRET_KEY") or os.urandom(32)
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

# ---------------------------------------------------------------------------
# AWS Configuration (Reads from Environment Variables or EC2 IAM Instance Role)
# ---------------------------------------------------------------------------
AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
USE_LOCAL_DB_ENV = os.environ.get("USE_LOCAL_DB", "auto").strip().lower()
LOCAL_DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "local_dev_data.json")

TABLE_NAMES = {
    "users": os.environ.get("DYNAMODB_USERS_TABLE", "Users"),
    "restaurants": os.environ.get("DYNAMODB_RESTAURANTS_TABLE", "Restaurants"),
    "food_items": os.environ.get("DYNAMODB_FOOD_ITEMS_TABLE", "FoodItems"),
    "orders": os.environ.get("DYNAMODB_ORDERS_TABLE", "Orders"),
    "delivery_partners": os.environ.get("DYNAMODB_DELIVERY_PARTNERS_TABLE", "DeliveryPartners"),
    "notifications": os.environ.get("DYNAMODB_NOTIFICATIONS_TABLE", "Notifications"),
}

STRIPE_SECRET_KEY = os.environ.get("STRIPE_SECRET_KEY", "").strip()
STRIPE_PUBLISHABLE_KEY = os.environ.get("STRIPE_PUBLISHABLE_KEY", "").strip()

try:
    import stripe as stripe_sdk
except ImportError:
    stripe_sdk = None

INDIAN_CITIES = [
    {"city": "Tirupati", "state": "Andhra Pradesh", "pin": "517501", "lat": 13.6288, "lng": 79.4192},
    {"city": "Rajampet", "state": "Andhra Pradesh", "pin": "516115", "lat": 14.1954, "lng": 79.1583},
    {"city": "Nellore", "state": "Andhra Pradesh", "pin": "524001", "lat": 14.4426, "lng": 79.9865},
    {"city": "Chennai", "state": "Tamil Nadu", "pin": "600001", "lat": 13.0827, "lng": 80.2707},
    {"city": "Hyderabad", "state": "Telangana", "pin": "500001", "lat": 17.3850, "lng": 78.4867},
    {"city": "Bengaluru", "state": "Karnataka", "pin": "560001", "lat": 12.9716, "lng": 77.5946},
    {"city": "Vijayawada", "state": "Andhra Pradesh", "pin": "520001", "lat": 16.5062, "lng": 80.6480},
    {"city": "Visakhapatnam", "state": "Andhra Pradesh", "pin": "530001", "lat": 17.6868, "lng": 83.2185},
    {"city": "Mumbai", "state": "Maharashtra", "pin": "400001", "lat": 19.0760, "lng": 72.8777},
    {"city": "Delhi", "state": "Delhi", "pin": "110001", "lat": 28.6139, "lng": 77.2090},
]

FOOD_CATEGORIES = [
    "South Indian",
    "North Indian",
    "Biryani",
    "Chinese",
    "Fast Food",
    "Snacks",
    "Desserts",
    "Beverages",
]

VALID_ORDER_STATUSES = [
    "Pending",
    "Accepted",
    "Preparing",
    "Ready for Pickup",
    "Out for Delivery",
    "Delivered",
    "Cancelled",
]

VALID_ROLES = {"customer", "restaurant", "delivery"}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def is_valid_indian_pin(pin: str) -> bool:
    return bool(re.match(r"^[1-9][0-9]{5}$", (pin or "").strip()))


def format_inr(paise: int) -> str:
    safe = int(round(paise or 0))
    rupees = safe / 100.0
    if safe % 100 == 0:
        return f"₹{int(rupees):,}"
    return f"₹{rupees:,.2f}"


def city_meta(city_name: str) -> dict:
    for c in INDIAN_CITIES:
        if c["city"].lower() == (city_name or "").strip().lower():
            return c
    return INDIAN_CITIES[0]


def decimal_to_float(obj):
    if isinstance(obj, list):
        return [decimal_to_float(item) for item in obj]
    if isinstance(obj, dict):
        return {k: decimal_to_float(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def float_to_decimal(obj):
    if isinstance(obj, list):
        return [float_to_decimal(item) for item in obj]
    if isinstance(obj, dict):
        return {k: float_to_decimal(v) for k, v in obj.items()}
    if isinstance(obj, float):
        return Decimal(str(obj))
    return obj


# ---------------------------------------------------------------------------
# Data Layer: AWS DynamoDB + SNS with Seamless Local Development Fallback
# ---------------------------------------------------------------------------
class CloudDataStore:
    def __init__(self):
        self.mode = "local"
        self.dynamodb = None
        self.sns = None
        self.tables = {}
        self._init_aws_or_fallback()

    def _init_aws_or_fallback(self):
        if USE_LOCAL_DB_ENV == "true":
            print("[FOODORA] Running in LOCAL DEVELOPMENT MODE (USE_LOCAL_DB=true).")
            self._ensure_local_seed()
            return

        try:
            self.dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
            self.sns = boto3.client("sns", region_name=AWS_REGION)
            users_table = self.dynamodb.Table(TABLE_NAMES["users"])
            users_table.load()

            for key, table_name in TABLE_NAMES.items():
                self.tables[key] = self.dynamodb.Table(table_name)

            self.mode = "aws"
            print(f"[FOODORA] Connected to Amazon DynamoDB in region {AWS_REGION}.")
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            self.mode = "local"
            print(
                f"[FOODORA] AWS DynamoDB unavailable ({exc.__class__.__name__}). "
                "Using LOCAL DEVELOPMENT MODE with local_dev_data.json."
            )
            self._ensure_local_seed()

    def _load_local(self) -> dict:
        if not os.path.exists(LOCAL_DB_FILE):
            self._ensure_local_seed()
        with open(LOCAL_DB_FILE, "r", encoding="utf-8") as f:
            return json.load(f)

    def _save_local(self, data: dict):
        with open(LOCAL_DB_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)

    def _ensure_local_seed(self):
        if os.path.exists(LOCAL_DB_FILE):
            return

        demo_password_hash = generate_password_hash("Password123!")
        seed_data = {
            "users": [
                {
                    "user_id": "usr_cust_01",
                    "name": "Karthik Reddy",
                    "email": "customer@foodora.in",
                    "password_hash": demo_password_hash,
                    "phone": "+91 98490 12345",
                    "role": "customer",
                    "location": "Tirupati",
                    "address": {
                        "house_no": "Flat 302, Sri Sai Towers",
                        "street": "AIR Bypass Road",
                        "area": "Balaji Colony",
                        "city": "Tirupati",
                        "state": "Andhra Pradesh",
                        "pincode": "517501",
                        "landmark": "Near SV University Gate",
                    },
                    "created_at": now_iso(),
                },
                {
                    "user_id": "usr_rest_01",
                    "name": "Lakshmi Narayana",
                    "email": "restaurant@foodora.in",
                    "password_hash": demo_password_hash,
                    "phone": "+91 98481 22334",
                    "role": "restaurant",
                    "location": "Tirupati",
                    "created_at": now_iso(),
                },
                {
                    "user_id": "usr_rest_02",
                    "name": "Imran Siddiqui",
                    "email": "biryani@foodora.in",
                    "password_hash": demo_password_hash,
                    "phone": "+91 98482 33445",
                    "role": "restaurant",
                    "location": "Hyderabad",
                    "created_at": now_iso(),
                },
                {
                    "user_id": "usr_deliv_01",
                    "name": "Ravi Kumar",
                    "email": "delivery@foodora.in",
                    "password_hash": demo_password_hash,
                    "phone": "+91 98483 44556",
                    "role": "delivery",
                    "location": "Tirupati",
                    "created_at": now_iso(),
                },
            ],
            "restaurants": [
                {
                    "restaurant_id": "rest_01",
                    "owner_id": "usr_rest_01",
                    "restaurant_name": "Sapthagiri Tiffins & Kitchen",
                    "address": "14-2-88 Prakasam Road, Tirupati, AP 517501",
                    "location": "Tirupati",
                    "contact_number": "+91 98481 22334",
                    "cuisine": "South Indian · Snacks · Desserts",
                    "rating": 4.8,
                    "delivery_time": "25–30 mins",
                    "status": "Open",
                },
                {
                    "restaurant_id": "rest_02",
                    "owner_id": "usr_rest_02",
                    "restaurant_name": "Nizam Handi & Tandoor",
                    "address": "Road No. 12, Banjara Hills, Hyderabad, TS 500034",
                    "location": "Hyderabad",
                    "contact_number": "+91 98482 33445",
                    "cuisine": "Biryani · North Indian · Chinese",
                    "rating": 4.9,
                    "delivery_time": "30–35 mins",
                    "status": "Open",
                },
                {
                    "restaurant_id": "rest_03",
                    "owner_id": "usr_rest_01",
                    "restaurant_name": "Foodora Urban Bites",
                    "address": "MG Road, Indiranagar, Bengaluru, KA 560038",
                    "location": "Bengaluru",
                    "contact_number": "+91 98450 55667",
                    "cuisine": "Fast Food · Snacks · Beverages",
                    "rating": 4.7,
                    "delivery_time": "20–25 mins",
                    "status": "Open",
                },
            ],
            "food_items": [
                # South Indian
                {
                    "food_id": "food_dosa",
                    "restaurant_id": "rest_01",
                    "food_name": "Masala Dosa",
                    "category": "South Indian",
                    "price_paise": 8000,
                    "is_veg": True,
                    "description": "Crispy golden dosa filled with spiced potato masala, sambar, and coconut chutney.",
                    "image_url": "/dish-art/food_dosa.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_idli",
                    "restaurant_id": "rest_01",
                    "food_name": "Idli (3 Pcs)",
                    "category": "South Indian",
                    "price_paise": 4000,
                    "is_veg": True,
                    "description": "Steamed fluffy rice cakes served with hot sambar and fresh coconut chutney.",
                    "image_url": "/dish-art/food_idli.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_vada",
                    "restaurant_id": "rest_01",
                    "food_name": "Medu Vada (2 Pcs)",
                    "category": "South Indian",
                    "price_paise": 3500,
                    "is_veg": True,
                    "description": "Crisp urad dal fritters tempered with curry leaves, ginger, and black pepper.",
                    "image_url": "/dish-art/food_vada.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_puri",
                    "restaurant_id": "rest_01",
                    "food_name": "Puri Bhaji",
                    "category": "South Indian",
                    "price_paise": 6000,
                    "is_veg": True,
                    "description": "Puffed whole-wheat puris paired with classic spiced potato kurma.",
                    "image_url": "/dish-art/food_puri.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_pongal",
                    "restaurant_id": "rest_01",
                    "food_name": "Ghee Ven Pongal",
                    "category": "South Indian",
                    "price_paise": 7000,
                    "is_veg": True,
                    "description": "Warm rice and moong dal tempered with cow ghee, cashews, and cumin.",
                    "image_url": "/dish-art/food_pongal.svg",
                    "availability": True,
                },
                # Biryani
                {
                    "food_id": "food_cbiryani",
                    "restaurant_id": "rest_02",
                    "food_name": "Chicken Biryani",
                    "category": "Biryani",
                    "price_paise": 18000,
                    "is_veg": False,
                    "description": "Hyderabadi dum biryani layered with saffron basmati rice, tender chicken, and salan.",
                    "image_url": "/dish-art/food_cbiryani.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_vbiryani",
                    "restaurant_id": "rest_02",
                    "food_name": "Veg Biryani",
                    "category": "Biryani",
                    "price_paise": 14000,
                    "is_veg": True,
                    "description": "Aromatic basmati slow-cooked with seasonal vegetables, mint, and raita.",
                    "image_url": "/dish-art/food_vbiryani.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_pbiryani",
                    "restaurant_id": "rest_02",
                    "food_name": "Paneer Biryani",
                    "category": "Biryani",
                    "price_paise": 16000,
                    "is_veg": True,
                    "description": "Char-grilled paneer cubes layered inside fragrant dum biryani rice.",
                    "image_url": "/dish-art/food_pbiryani.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_mbiryani",
                    "restaurant_id": "rest_02",
                    "food_name": "Mutton Biryani",
                    "category": "Biryani",
                    "price_paise": 25000,
                    "is_veg": False,
                    "description": "Royal slow-cooked tender goat pieces with whole spices and saffron milk.",
                    "image_url": "/dish-art/food_mbiryani.svg",
                    "availability": True,
                },
                # North Indian & Chinese
                {
                    "food_id": "food_paneer_bm",
                    "restaurant_id": "rest_02",
                    "food_name": "Paneer Butter Masala",
                    "category": "North Indian",
                    "price_paise": 18000,
                    "is_veg": True,
                    "description": "Soft paneer simmered in creamy tomato-cashew makhani gravy.",
                    "image_url": "/dish-art/food_paneer_bm.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_naan",
                    "restaurant_id": "rest_02",
                    "food_name": "Butter Naan",
                    "category": "North Indian",
                    "price_paise": 4000,
                    "is_veg": True,
                    "description": "Tandoor-baked leavened flatbread brushed with melted butter.",
                    "image_url": "/dish-art/food_naan.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_chole",
                    "restaurant_id": "rest_02",
                    "food_name": "Chole Bhature",
                    "category": "North Indian",
                    "price_paise": 10000,
                    "is_veg": True,
                    "description": "Punjabi spiced chickpea curry with two fluffy golden bhaturas.",
                    "image_url": "/dish-art/food_chole.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_fried_rice",
                    "restaurant_id": "rest_02",
                    "food_name": "Veg Fried Rice",
                    "category": "Chinese",
                    "price_paise": 12000,
                    "is_veg": True,
                    "description": "Wok-tossed Indo-Chinese basmati rice with crunchy veggies and spring onions.",
                    "image_url": "/dish-art/food_fried_rice.svg",
                    "availability": True,
                },
                # Snacks & Fast Food
                {
                    "food_id": "food_samosa",
                    "restaurant_id": "rest_01",
                    "food_name": "Samosa (2 Pcs)",
                    "category": "Snacks",
                    "price_paise": 2000,
                    "is_veg": True,
                    "description": "Crisp golden pastry filled with spiced potato and green peas with mint chutney.",
                    "image_url": "/dish-art/food_samosa.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_burger",
                    "restaurant_id": "rest_03",
                    "food_name": "Veg Burger",
                    "category": "Fast Food",
                    "price_paise": 9900,
                    "is_veg": True,
                    "description": "Crispy aloo tikki patty, melted cheese, mint mayo, and crisp lettuce.",
                    "image_url": "/dish-art/food_burger.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_fries",
                    "restaurant_id": "rest_03",
                    "food_name": "French Fries",
                    "category": "Snacks",
                    "price_paise": 8900,
                    "is_veg": True,
                    "description": "Crisp golden potato fries tossed in tangy peri-peri spice mix.",
                    "image_url": "/dish-art/food_fries.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_pizza",
                    "restaurant_id": "rest_03",
                    "food_name": "Pizza (Classic Veg)",
                    "category": "Fast Food",
                    "price_paise": 14900,
                    "is_veg": True,
                    "description": "Stone-baked crust with rich tomato sauce, mozzarella cheese, and basil.",
                    "image_url": "/dish-art/food_pizza.svg",
                    "availability": True,
                },
                # Desserts & Beverages
                {
                    "food_id": "food_gulab_jamun",
                    "restaurant_id": "rest_01",
                    "food_name": "Gulab Jamun (2 Pcs)",
                    "category": "Desserts",
                    "price_paise": 5000,
                    "is_veg": True,
                    "description": "Warm milk dumplings soaked in saffron-cardamom sugar syrup.",
                    "image_url": "/dish-art/food_gulab_jamun.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_ice_cream",
                    "restaurant_id": "rest_03",
                    "food_name": "Ice Cream",
                    "category": "Desserts",
                    "price_paise": 7000,
                    "is_veg": True,
                    "description": "Creamy double scoop vanilla and chocolate topped with roasted nuts.",
                    "image_url": "/dish-art/food_ice_cream.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_rasmalai",
                    "restaurant_id": "rest_01",
                    "food_name": "Rasmalai",
                    "category": "Desserts",
                    "price_paise": 9000,
                    "is_veg": True,
                    "description": "Soft chenna discs chilled in saffron rabri milk with pistachios.",
                    "image_url": "/dish-art/food_rasmalai.svg",
                    "availability": True,
                },
                {
                    "food_id": "food_coffee",
                    "restaurant_id": "rest_01",
                    "food_name": "Madras Filter Coffee",
                    "category": "Beverages",
                    "price_paise": 3500,
                    "is_veg": True,
                    "description": "Traditional frothy South Indian degree coffee served hot.",
                    "image_url": "/dish-art/food_coffee.svg",
                    "availability": True,
                },
            ],
            "delivery_partners": [
                {
                    "delivery_partner_id": "usr_deliv_01",
                    "name": "Ravi Kumar",
                    "phone": "+91 98483 44556",
                    "location": "Tirupati",
                    "availability": True,
                    "active_order_id": "ORD-IN-1002",
                }
            ],
            "orders": [
                {
                    "order_id": "ORD-IN-1002",
                    "user_id": "usr_cust_01",
                    "customer_name": "Karthik Reddy",
                    "restaurant_id": "rest_01",
                    "restaurant_name": "Sapthagiri Tiffins & Kitchen",
                    "food_items": [
                        {"food_id": "food_dosa", "food_name": "Masala Dosa", "price_paise": 8000, "quantity": 2},
                        {"food_id": "food_gulab_jamun", "food_name": "Gulab Jamun (2 Pcs)", "price_paise": 5000, "quantity": 1},
                    ],
                    "subtotal_paise": 21000,
                    "delivery_fee_paise": 3000,
                    "platform_fee_paise": 500,
                    "discount_paise": 0,
                    "total_paise": 24500,
                    "transaction_id": "pay_in_test_990021",
                    "payment_status": "Paid",
                    "payment_method": "UPI (karthik@okaxis)",
                    "delivery_address": "Flat 302, Sri Sai Towers, AIR Bypass Road, Balaji Colony, Tirupati, Andhra Pradesh - 517501 (Near SV University Gate)",
                    "delivery_partner_id": "usr_deliv_01",
                    "delivery_partner_name": "Ravi Kumar",
                    "restaurant_lat": 13.6355,
                    "restaurant_lng": 79.4244,
                    "customer_lat": 13.6228,
                    "customer_lng": 79.4092,
                    "driver_lat": 13.6295,
                    "driver_lng": 79.4172,
                    "order_status": "Out for Delivery",
                    "created_at": now_iso(),
                },
                {
                    "order_id": "ORD-IN-1001",
                    "user_id": "usr_cust_01",
                    "customer_name": "Karthik Reddy",
                    "restaurant_id": "rest_02",
                    "restaurant_name": "Nizam Handi & Tandoor",
                    "food_items": [
                        {"food_id": "food_cbiryani", "food_name": "Chicken Biryani", "price_paise": 18000, "quantity": 1},
                        {"food_id": "food_naan", "food_name": "Butter Naan", "price_paise": 4000, "quantity": 2},
                    ],
                    "subtotal_paise": 26000,
                    "delivery_fee_paise": 3000,
                    "platform_fee_paise": 500,
                    "discount_paise": 0,
                    "total_paise": 29500,
                    "transaction_id": "pay_in_test_990018",
                    "payment_status": "Paid",
                    "payment_method": "Test Card •••• 4242",
                    "delivery_address": "Flat 302, Sri Sai Towers, AIR Bypass Road, Balaji Colony, Tirupati, Andhra Pradesh - 517501",
                    "delivery_partner_id": "usr_deliv_01",
                    "delivery_partner_name": "Ravi Kumar",
                    "restaurant_lat": 13.6355,
                    "restaurant_lng": 79.4244,
                    "customer_lat": 13.6228,
                    "customer_lng": 79.4092,
                    "driver_lat": 13.6228,
                    "driver_lng": 79.4092,
                    "order_status": "Delivered",
                    "created_at": now_iso(),
                },
            ],
            "notifications": [
                {
                    "notification_id": "notif_in_02",
                    "user_id": "usr_cust_01",
                    "order_id": "ORD-IN-1002",
                    "message": "Ravi Kumar picked up your Masala Dosa order (ORD-IN-1002) in Tirupati.",
                    "notification_type": "Out for Delivery",
                    "created_at": now_iso(),
                    "status": "Unread",
                },
                {
                    "notification_id": "notif_in_01",
                    "user_id": "usr_cust_01",
                    "order_id": "ORD-IN-1001",
                    "message": "Order ORD-IN-1001 (₹295) has been delivered. Enjoy your meal with FOODORA!",
                    "notification_type": "Delivered",
                    "created_at": now_iso(),
                    "status": "Read",
                },
            ],
        }
        self._save_local(seed_data)

    # ---- Users CRUD ----
    def get_user_by_email(self, email: str):
        email = email.strip().lower()
        if self.mode == "aws":
            resp = self.tables["users"].scan(
                FilterExpression="email = :email",
                ExpressionAttributeValues={":email": email},
            )
            items = resp.get("Items", [])
            return decimal_to_float(items[0]) if items else None

        data = self._load_local()
        for user in data["users"]:
            if user["email"].lower() == email:
                return user
        return None

    def get_user_by_id(self, user_id: str):
        if self.mode == "aws":
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return decimal_to_float(item) if item else None

        data = self._load_local()
        return next((u for u in data["users"] if u["user_id"] == user_id), None)

    def create_user(self, user: dict):
        if self.mode == "aws":
            self.tables["users"].put_item(Item=float_to_decimal(user))
            return user

        data = self._load_local()
        data["users"].append(user)
        self._save_local(data)
        return user

    def update_user_profile(self, user_id: str, updates: dict):
        if self.mode == "aws":
            expr_parts = []
            attr_names = {}
            attr_vals = {}
            for key, val in updates.items():
                expr_parts.append(f"#{key} = :{key}")
                attr_names[f"#{key}"] = key
                attr_vals[f":{key}"] = float_to_decimal(val)
            self.tables["users"].update_item(
                Key={"user_id": user_id},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ExpressionAttributeNames=attr_names,
                ExpressionAttributeValues=attr_vals,
            )
            return self.get_user_by_id(user_id)

        data = self._load_local()
        for user in data["users"]:
            if user["user_id"] == user_id:
                user.update(updates)
                self._save_local(data)
                return user
        return None

    # ---- Restaurants CRUD ----
    def list_restaurants(self):
        if self.mode == "aws":
            resp = self.tables["restaurants"].scan()
            return decimal_to_float(resp.get("Items", []))
        return self._load_local()["restaurants"]

    def get_restaurant(self, restaurant_id: str):
        if self.mode == "aws":
            resp = self.tables["restaurants"].get_item(Key={"restaurant_id": restaurant_id})
            item = resp.get("Item")
            return decimal_to_float(item) if item else None
        return next(
            (r for r in self._load_local()["restaurants"] if r["restaurant_id"] == restaurant_id),
            None,
        )

    def get_restaurant_by_owner(self, owner_id: str):
        if self.mode == "aws":
            resp = self.tables["restaurants"].scan(
                FilterExpression="owner_id = :oid",
                ExpressionAttributeValues={":oid": owner_id},
            )
            items = resp.get("Items", [])
            return decimal_to_float(items[0]) if items else None
        return next(
            (r for r in self._load_local()["restaurants"] if r["owner_id"] == owner_id),
            None,
        )

    def create_restaurant(self, restaurant: dict):
        if self.mode == "aws":
            self.tables["restaurants"].put_item(Item=float_to_decimal(restaurant))
            return restaurant
        data = self._load_local()
        data["restaurants"].append(restaurant)
        self._save_local(data)
        return restaurant

    # ---- FoodItems CRUD ----
    def list_food_items(self, restaurant_id: str = None):
        if self.mode == "aws":
            if restaurant_id:
                try:
                    resp = self.tables["food_items"].query(
                        IndexName="restaurant_id-index",
                        KeyConditionExpression=Key("restaurant_id").eq(restaurant_id),
                    )
                    return decimal_to_float(resp.get("Items", []))
                except ClientError:
                    resp = self.tables["food_items"].scan(
                        FilterExpression="restaurant_id = :rid",
                        ExpressionAttributeValues={":rid": restaurant_id},
                    )
                    return decimal_to_float(resp.get("Items", []))
            resp = self.tables["food_items"].scan()
            return decimal_to_float(resp.get("Items", []))

        items = self._load_local()["food_items"]
        if restaurant_id:
            return [i for i in items if i["restaurant_id"] == restaurant_id]
        return items

    def get_food_item(self, food_id: str):
        if self.mode == "aws":
            resp = self.tables["food_items"].get_item(Key={"food_id": food_id})
            item = resp.get("Item")
            return decimal_to_float(item) if item else None
        return next((i for i in self._load_local()["food_items"] if i["food_id"] == food_id), None)

    def create_food_item(self, item: dict):
        if self.mode == "aws":
            self.tables["food_items"].put_item(Item=float_to_decimal(item))
            return item
        data = self._load_local()
        data["food_items"].append(item)
        self._save_local(data)
        return item

    def update_food_item(self, food_id: str, updates: dict):
        if self.mode == "aws":
            expr_parts = []
            attr_names = {}
            attr_vals = {}
            for key, val in updates.items():
                expr_parts.append(f"#{key} = :{key}")
                attr_names[f"#{key}"] = key
                attr_vals[f":{key}"] = float_to_decimal(val)
            self.tables["food_items"].update_item(
                Key={"food_id": food_id},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ExpressionAttributeNames=attr_names,
                ExpressionAttributeValues=attr_vals,
            )
            return self.get_food_item(food_id)

        data = self._load_local()
        for item in data["food_items"]:
            if item["food_id"] == food_id:
                item.update(updates)
                self._save_local(data)
                return item
        return None

    def delete_food_item(self, food_id: str):
        if self.mode == "aws":
            self.tables["food_items"].delete_item(Key={"food_id": food_id})
            return True
        data = self._load_local()
        before = len(data["food_items"])
        data["food_items"] = [i for i in data["food_items"] if i["food_id"] != food_id]
        self._save_local(data)
        return len(data["food_items"]) < before

    # ---- DeliveryPartners CRUD ----
    def create_delivery_partner(self, partner: dict):
        if self.mode == "aws":
            self.tables["delivery_partners"].put_item(Item=float_to_decimal(partner))
            return partner
        data = self._load_local()
        data["delivery_partners"].append(partner)
        self._save_local(data)
        return partner

    def get_delivery_partner(self, partner_id: str):
        if self.mode == "aws":
            resp = self.tables["delivery_partners"].get_item(
                Key={"delivery_partner_id": partner_id}
            )
            item = resp.get("Item")
            return decimal_to_float(item) if item else None
        return next(
            (
                p
                for p in self._load_local()["delivery_partners"]
                if p["delivery_partner_id"] == partner_id
            ),
            None,
        )

    def list_available_delivery_partners(self):
        if self.mode == "aws":
            resp = self.tables["delivery_partners"].scan(
                FilterExpression="availability = :avail",
                ExpressionAttributeValues={":avail": True},
            )
            return decimal_to_float(resp.get("Items", []))
        return [p for p in self._load_local()["delivery_partners"] if p.get("availability")]

    def update_delivery_partner(self, partner_id: str, updates: dict):
        if self.mode == "aws":
            expr_parts = []
            attr_names = {}
            attr_vals = {}
            for key, val in updates.items():
                expr_parts.append(f"#{key} = :{key}")
                attr_names[f"#{key}"] = key
                attr_vals[f":{key}"] = val
            self.tables["delivery_partners"].update_item(
                Key={"delivery_partner_id": partner_id},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ExpressionAttributeNames=attr_names,
                ExpressionAttributeValues=attr_vals,
            )
            return self.get_delivery_partner(partner_id)

        data = self._load_local()
        for partner in data["delivery_partners"]:
            if partner["delivery_partner_id"] == partner_id:
                partner.update(updates)
                self._save_local(data)
                return partner
        return None

    # ---- Orders CRUD & GSI Queries ----
    def create_order(self, order: dict):
        if self.mode == "aws":
            self.tables["orders"].put_item(Item=float_to_decimal(order))
            return order
        data = self._load_local()
        data["orders"].insert(0, order)
        self._save_local(data)
        return order

    def get_order(self, order_id: str):
        if self.mode == "aws":
            resp = self.tables["orders"].get_item(Key={"order_id": order_id})
            item = resp.get("Item")
            return decimal_to_float(item) if item else None
        return next((o for o in self._load_local()["orders"] if o["order_id"] == order_id), None)

    def list_orders_by_user(self, user_id: str):
        if self.mode == "aws":
            try:
                resp = self.tables["orders"].query(
                    IndexName="user_id-index",
                    KeyConditionExpression=Key("user_id").eq(user_id),
                )
                items = decimal_to_float(resp.get("Items", []))
            except ClientError:
                resp = self.tables["orders"].scan(
                    FilterExpression="user_id = :uid",
                    ExpressionAttributeValues={":uid": user_id},
                )
                items = decimal_to_float(resp.get("Items", []))
            return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)

        orders = [o for o in self._load_local()["orders"] if o["user_id"] == user_id]
        return sorted(orders, key=lambda x: x.get("created_at", ""), reverse=True)

    def list_orders_by_restaurant(self, restaurant_id: str):
        if self.mode == "aws":
            try:
                resp = self.tables["orders"].query(
                    IndexName="restaurant_id-index",
                    KeyConditionExpression=Key("restaurant_id").eq(restaurant_id),
                )
                items = decimal_to_float(resp.get("Items", []))
            except ClientError:
                resp = self.tables["orders"].scan(
                    FilterExpression="restaurant_id = :rid",
                    ExpressionAttributeValues={":rid": restaurant_id},
                )
                items = decimal_to_float(resp.get("Items", []))
            return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)

        orders = [o for o in self._load_local()["orders"] if o["restaurant_id"] == restaurant_id]
        return sorted(orders, key=lambda x: x.get("created_at", ""), reverse=True)

    def list_orders_for_delivery(self, delivery_partner_id: str):
        if self.mode == "aws":
            resp = self.tables["orders"].scan()
            all_orders = decimal_to_float(resp.get("Items", []))
        else:
            all_orders = self._load_local()["orders"]

        relevant = [
            o
            for o in all_orders
            if o.get("delivery_partner_id") == delivery_partner_id
            or (
                not o.get("delivery_partner_id")
                and o.get("order_status") in ("Accepted", "Preparing", "Ready for Pickup")
            )
        ]
        return sorted(relevant, key=lambda x: x.get("created_at", ""), reverse=True)

    def update_order(self, order_id: str, updates: dict):
        if self.mode == "aws":
            expr_parts = []
            attr_names = {}
            attr_vals = {}
            for key, val in updates.items():
                expr_parts.append(f"#{key} = :{key}")
                attr_names[f"#{key}"] = key
                attr_vals[f":{key}"] = float_to_decimal(val)
            self.tables["orders"].update_item(
                Key={"order_id": order_id},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ExpressionAttributeNames=attr_names,
                ExpressionAttributeValues=attr_vals,
            )
            return self.get_order(order_id)

        data = self._load_local()
        for order in data["orders"]:
            if order["order_id"] == order_id:
                order.update(updates)
                self._save_local(data)
                return order
        return None

    # ---- Notifications & Amazon SNS Dispatch ----
    def create_and_publish_notification(
        self, user_id: str, order_id: str, message: str, notification_type: str
    ):
        notif = {
            "notification_id": f"notif_{uuid.uuid4().hex[:10]}",
            "user_id": user_id,
            "order_id": order_id,
            "message": message,
            "notification_type": notification_type,
            "created_at": now_iso(),
            "status": "Unread",
        }

        if self.mode == "aws" and self.sns and SNS_TOPIC_ARN:
            try:
                self.sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=f"FOODORA Order {order_id}: {notification_type}",
                    Message=message,
                )
            except (ClientError, BotoCoreError) as exc:
                print(f"[FOODORA SNS Warning] Failed to publish SNS message: {exc}")

        if self.mode == "aws":
            self.tables["notifications"].put_item(Item=notif)
        else:
            data = self._load_local()
            data["notifications"].insert(0, notif)
            self._save_local(data)

        return notif

    def list_notifications_by_user(self, user_id: str):
        if self.mode == "aws":
            resp = self.tables["notifications"].scan(
                FilterExpression="user_id = :uid",
                ExpressionAttributeValues={":uid": user_id},
            )
            items = decimal_to_float(resp.get("Items", []))
            return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)

        notifs = [n for n in self._load_local()["notifications"] if n["user_id"] == user_id]
        return sorted(notifs, key=lambda x: x.get("created_at", ""), reverse=True)

    def mark_notification_read(self, notification_id: str, user_id: str):
        if self.mode == "aws":
            resp = self.tables["notifications"].get_item(Key={"notification_id": notification_id})
            item = resp.get("Item")
            if item and item.get("user_id") == user_id:
                self.tables["notifications"].update_item(
                    Key={"notification_id": notification_id},
                    UpdateExpression="SET #status = :st",
                    ExpressionAttributeNames={"#status": "status"},
                    ExpressionAttributeValues={":st": "Read"},
                )
                return True
            return False

        data = self._load_local()
        for n in data["notifications"]:
            if n["notification_id"] == notification_id and n["user_id"] == user_id:
                n["status"] = "Read"
                self._save_local(data)
                return True
        return False


store = CloudDataStore()


# ---------------------------------------------------------------------------
# Security & Role-Based Access Control (RBAC)
# ---------------------------------------------------------------------------
def current_user():
    user_id = session.get("user_id")
    if not user_id:
        return None
    user = store.get_user_by_id(user_id)
    if not user:
        return None
    return {k: v for k, v in user.items() if k != "password_hash"}


def selected_city_name() -> str:
    city = session.get("selected_city")
    if city:
        return city
    user = current_user()
    if user and user.get("location"):
        return user["location"]
    return "Tirupati"


def login_required(is_api=False):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                if is_api:
                    return jsonify({"error": "Authentication required."}), 401
                return redirect(url_for("login_page"))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def role_required(allowed_roles, is_api=False):
    allowed = {allowed_roles} if isinstance(allowed_roles, str) else set(allowed_roles)

    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = current_user()
            if not user:
                if is_api:
                    return jsonify({"error": "Authentication required."}), 401
                return redirect(url_for("login_page"))
            if user.get("role") not in allowed:
                if is_api:
                    return jsonify({"error": "Forbidden: insufficient role permissions."}), 403
                role = user.get("role")
                if role == "restaurant":
                    return redirect(url_for("restaurant_dashboard"))
                if role == "delivery":
                    return redirect(url_for("delivery_dashboard"))
                return redirect(url_for("customer_dashboard"))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def dashboard_url_for_role(role: str) -> str:
    if role == "restaurant":
        return url_for("restaurant_dashboard")
    if role == "delivery":
        return url_for("delivery_dashboard")
    return url_for("customer_dashboard")


# ---------------------------------------------------------------------------
# Built-in SVG Indian Dish Illustration Route (No static/ folder needed)
# ---------------------------------------------------------------------------
@app.route("/dish-art/<food_id>.svg")
def dish_artwork(food_id: str):
    item = store.get_food_item(food_id)
    category = (item.get("category") if item else "South Indian") or "South Indian"
    title = (item.get("food_name") if item else "Indian Special") or "Indian Special"

    palettes = {
        "South Indian": ("#FFF7ED", "#D97706", "#15803D"),
        "North Indian": ("#FEF2F2", "#DC2626", "#F59E0B"),
        "Biryani": ("#FFFBEB", "#B45309", "#EA580C"),
        "Chinese": ("#F0FDF4", "#15803D", "#EA580C"),
        "Fast Food": ("#FFF7ED", "#EA580C", "#FACC15"),
        "Snacks": ("#FEF3C7", "#B45309", "#16A34A"),
        "Desserts": ("#FDF2F8", "#9D174D", "#F59E0B"),
        "Beverages": ("#FFFBEB", "#78350F", "#D97706"),
    }
    bg, primary, accent = palettes.get(category, ("#FFF7ED", "#EA580C", "#D97706"))
    safe_title = re.sub(r"[<>&\"']", "", title)[:26]
    safe_cat = re.sub(r"[<>&\"']", "", category).upper()

    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 280" width="400" height="280">
  <rect width="400" height="280" fill="{bg}"/>
  <circle cx="200" cy="128" r="88" fill="#FFFFFF" stroke="#FED7AA" stroke-width="3"/>
  <circle cx="200" cy="128" r="68" fill="{primary}" fill-opacity="0.16"/>
  <circle cx="200" cy="128" r="46" fill="{primary}" fill-opacity="0.30"/>
  <circle cx="182" cy="114" r="11" fill="{accent}"/>
  <circle cx="222" cy="140" r="9" fill="{primary}"/>
  <circle cx="215" cy="108" r="6" fill="#16A34A" fill-opacity="0.8"/>
  <text x="200" y="244" text-anchor="middle" font-family="system-ui, sans-serif" font-size="14" font-weight="700" fill="#1C1917">{safe_title}</text>
  <text x="200" y="264" text-anchor="middle" font-family="system-ui, sans-serif" font-size="10" font-weight="600" letter-spacing="1.5" fill="#78716C">{safe_cat}</text>
</svg>"""
    return Response(svg, mimetype="image/svg+xml")


# ---------------------------------------------------------------------------
# HTML Page Routes (All templates reside inside templates/)
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    user = current_user()
    restaurants = store.list_restaurants()
    food_items = store.list_food_items()
    return render_template(
        "index.html",
        user=user,
        restaurants=restaurants,
        food_items=food_items[:6],
        categories=FOOD_CATEGORIES,
        indian_cities=INDIAN_CITIES,
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/login")
def login_page():
    user = current_user()
    if user:
        return redirect(dashboard_url_for_role(user["role"]))
    return render_template("login.html", user=None, selected_city=selected_city_name())


@app.route("/register")
def register_page():
    user = current_user()
    if user:
        return redirect(dashboard_url_for_role(user["role"]))
    return render_template(
        "register.html",
        user=None,
        indian_cities=INDIAN_CITIES,
        selected_city=selected_city_name(),
    )


@app.route("/logout")
def logout_page():
    session.clear()
    return redirect(url_for("login_page"))


@app.route("/customer/dashboard")
@role_required("customer")
def customer_dashboard():
    return render_template(
        "customer_dashboard.html",
        user=current_user(),
        indian_cities=INDIAN_CITIES,
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/restaurant/dashboard")
@role_required("restaurant")
def restaurant_dashboard():
    return render_template(
        "restaurant_dashboard.html",
        user=current_user(),
        categories=FOOD_CATEGORIES,
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/delivery/dashboard")
@role_required("delivery")
def delivery_dashboard():
    return render_template(
        "delivery_dashboard.html",
        user=current_user(),
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/menu")
def menu_page():
    return render_template(
        "menu.html",
        user=current_user(),
        categories=FOOD_CATEGORIES,
        indian_cities=INDIAN_CITIES,
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/cart")
@role_required("customer")
def cart_page():
    return render_template(
        "cart.html",
        user=current_user(),
        indian_cities=INDIAN_CITIES,
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/orders")
@login_required()
def orders_page():
    return render_template(
        "orders.html",
        user=current_user(),
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


@app.route("/profile")
@login_required()
def profile_page():
    return render_template(
        "profile.html",
        user=current_user(),
        indian_cities=INDIAN_CITIES,
        selected_city=selected_city_name(),
        system_mode=store.mode,
    )


# ---------------------------------------------------------------------------
# REST API Endpoints: Indian Cities, Authentication & Profile
# ---------------------------------------------------------------------------
@app.route("/api/cities", methods=["GET"])
def api_list_cities():
    return jsonify({"cities": INDIAN_CITIES, "selected_city": selected_city_name()})


@app.route("/api/location", methods=["POST"])
def api_set_location():
    payload = request.get_json(silent=True) or {}
    city = (payload.get("city") or "").strip()
    if not city:
        return jsonify({"error": "City is required."}), 400
    session["selected_city"] = city
    return jsonify({"selected_city": city, "message": f"Delivering to your location: {city}"})


@app.route("/api/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    name = (payload.get("name") or "").strip()
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""
    phone = (payload.get("phone") or "").strip()
    role = (payload.get("role") or "customer").strip().lower()
    location = (payload.get("location") or "Tirupati").strip()
    pincode = (payload.get("pincode") or "").strip()

    if len(name) < 2:
        return jsonify({"error": "Full name must be at least 2 characters."}), 400
    if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400
    if len(phone) < 10:
        return jsonify({"error": "Please enter a valid 10-digit Indian mobile number."}), 400
    if role not in VALID_ROLES:
        return jsonify({"error": "Invalid account role selected."}), 400
    if pincode and not is_valid_indian_pin(pincode):
        return jsonify({"error": "Indian PIN code must be exactly 6 digits (e.g., 517501)."}), 400

    if store.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    c_info = city_meta(location)
    user_id = f"usr_{uuid.uuid4().hex[:10]}"
    user_record = {
        "user_id": user_id,
        "name": name,
        "email": email,
        "password_hash": generate_password_hash(password),
        "phone": phone,
        "role": role,
        "location": location,
        "address": {
            "house_no": (payload.get("house_no") or "Plot 12").strip(),
            "street": (payload.get("street") or "Main Road").strip(),
            "area": (payload.get("area") or "Central Colony").strip(),
            "city": location,
            "state": (payload.get("state") or c_info["state"]).strip(),
            "pincode": pincode or c_info["pin"],
            "landmark": (payload.get("landmark") or "").strip(),
        },
        "created_at": now_iso(),
    }
    store.create_user(user_record)

    if role == "restaurant":
        restaurant_name = (payload.get("restaurant_name") or f"{name}'s Indian Kitchen").strip()
        cuisine = (payload.get("cuisine") or "South Indian · North Indian").strip()
        store.create_restaurant(
            {
                "restaurant_id": f"rest_{uuid.uuid4().hex[:8]}",
                "owner_id": user_id,
                "restaurant_name": restaurant_name,
                "address": f"{location}, {c_info['state']} {pincode or c_info['pin']}",
                "location": location,
                "contact_number": phone,
                "cuisine": cuisine,
                "rating": 4.8,
                "delivery_time": "25–30 mins",
                "status": "Open",
            }
        )
    elif role == "delivery":
        store.create_delivery_partner(
            {
                "delivery_partner_id": user_id,
                "name": name,
                "phone": phone,
                "location": location,
                "availability": True,
                "active_order_id": "",
            }
        )

    session["user_id"] = user_id
    session["role"] = role
    session["selected_city"] = location
    session.setdefault("cart", [])

    return jsonify(
        {
            "message": "Registration successful.",
            "redirect": dashboard_url_for_role(role),
            "user": {k: v for k, v in user_record.items() if k != "password_hash"},
        }
    ), 201


@app.route("/api/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    session["role"] = user["role"]
    session["selected_city"] = user.get("location") or "Tirupati"
    session.setdefault("cart", [])

    return jsonify(
        {
            "message": "Signed in successfully.",
            "redirect": dashboard_url_for_role(user["role"]),
            "user": {k: v for k, v in user.items() if k != "password_hash"},
        }
    )


@app.route("/api/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Logged out successfully.", "redirect": url_for("login_page")})


@app.route("/api/me", methods=["GET"])
@login_required(is_api=True)
def api_me():
    return jsonify({"user": current_user(), "mode": store.mode, "selected_city": selected_city_name()})


@app.route("/api/profile", methods=["PUT"])
@login_required(is_api=True)
def api_update_profile():
    user = current_user()
    payload = request.get_json(silent=True) or {}
    name = (payload.get("name") or "").strip()
    phone = (payload.get("phone") or "").strip()
    address_in = payload.get("address") or {}
    new_password = payload.get("new_password") or ""

    if len(name) < 2:
        return jsonify({"error": "Name must be at least 2 characters."}), 400
    if len(phone) < 10:
        return jsonify({"error": "Enter a valid Indian mobile number."}), 400

    city = (address_in.get("city") or payload.get("location") or user.get("location") or "Tirupati").strip()
    pincode = (address_in.get("pincode") or "").strip()
    if pincode and not is_valid_indian_pin(pincode):
        return jsonify({"error": "Please enter a valid 6-digit Indian PIN Code (e.g., 517501)."}), 400

    c_info = city_meta(city)
    addr_obj = {
        "house_no": (address_in.get("house_no") or "").strip() or "Flat 101",
        "street": (address_in.get("street") or "").strip() or "Main Road",
        "area": (address_in.get("area") or "").strip() or "Central Area",
        "city": city,
        "state": (address_in.get("state") or c_info["state"]).strip(),
        "pincode": pincode or c_info["pin"],
        "landmark": (address_in.get("landmark") or "").strip(),
    }

    updates = {"name": name, "phone": phone, "location": city, "address": addr_obj}
    if new_password:
        if len(new_password) < 6:
            return jsonify({"error": "New password must be at least 6 characters."}), 400
        updates["password_hash"] = generate_password_hash(new_password)

    updated = store.update_user_profile(user["user_id"], updates)
    session["selected_city"] = city
    if user["role"] == "delivery":
        store.update_delivery_partner(user["user_id"], {"name": name, "phone": phone, "location": city})

    safe_user = {k: v for k, v in updated.items() if k != "password_hash"}
    return jsonify({"message": "Indian delivery profile updated successfully.", "user": safe_user})


# ---------------------------------------------------------------------------
# REST API Endpoints: Restaurants, Menu Management & INR Sales Dashboard
# ---------------------------------------------------------------------------
@app.route("/api/restaurants", methods=["GET"])
def api_list_restaurants():
    return jsonify({"restaurants": store.list_restaurants()})


@app.route("/api/menu", methods=["GET"])
def api_list_menu():
    restaurant_id = request.args.get("restaurant_id")
    category = (request.args.get("category") or "").strip().lower()
    query_text = (request.args.get("q") or "").strip().lower()
    veg_only = request.args.get("veg_only", "").lower() == "true"

    items = store.list_food_items(restaurant_id=restaurant_id or None)
    restaurants_by_id = {r["restaurant_id"]: r for r in store.list_restaurants()}

    enriched = []
    for item in items:
        if category and category != "all" and item.get("category", "").lower() != category:
            continue
        if veg_only and not item.get("is_veg", True):
            continue
        if query_text:
            haystack = (
                f"{item.get('food_name', '')} {item.get('description', '')} {item.get('category', '')}"
            ).lower()
            if query_text not in haystack:
                continue
        rest = restaurants_by_id.get(item.get("restaurant_id"), {})
        price_paise = int(item.get("price_paise", 0))
        enriched.append(
            {
                **item,
                "price_paise": price_paise,
                "price_formatted": format_inr(price_paise),
                "restaurant_name": rest.get("restaurant_name", "Partner Kitchen"),
                "restaurant_location": rest.get("location", ""),
            }
        )

    return jsonify({"items": enriched})


@app.route("/api/restaurant/my", methods=["GET"])
@role_required("restaurant", is_api=True)
def api_my_restaurant():
    user = current_user()
    rest = store.get_restaurant_by_owner(user["user_id"])
    if not rest:
        return jsonify({"error": "Restaurant profile not found."}), 404
    items = store.list_food_items(restaurant_id=rest["restaurant_id"])
    orders = store.list_orders_by_restaurant(rest["restaurant_id"])

    valid_orders = [o for o in orders if o.get("order_status") != "Cancelled"]
    revenue_paise = sum(int(o.get("total_paise", 0)) for o in valid_orders)
    sales = {
        "revenue_paise": revenue_paise,
        "revenue_formatted": format_inr(revenue_paise),
        "total_orders": len(valid_orders),
        "delivered_orders": sum(1 for o in valid_orders if o.get("order_status") == "Delivered"),
        "active_orders": sum(1 for o in valid_orders if o.get("order_status") != "Delivered"),
    }
    return jsonify({"restaurant": rest, "items": items, "orders": orders, "sales": sales})


@app.route("/api/restaurant/food", methods=["POST"])
@role_required("restaurant", is_api=True)
def api_add_food_item():
    user = current_user()
    rest = store.get_restaurant_by_owner(user["user_id"])
    if not rest:
        return jsonify({"error": "Restaurant profile not found."}), 404

    payload = request.get_json(silent=True) or {}
    food_name = (payload.get("food_name") or "").strip()
    category = (payload.get("category") or "").strip()
    description = (payload.get("description") or "").strip()
    image_url = (payload.get("image_url") or "").strip()
    is_veg = bool(payload.get("is_veg", True))

    try:
        if "price_paise" in payload:
            price_paise = int(payload["price_paise"])
        else:
            price_paise = int(round(float(payload.get("price_rupees", 0)) * 100))
    except (TypeError, ValueError):
        return jsonify({"error": "Price in ₹ must be a valid number."}), 400

    if len(food_name) < 2 or not category or price_paise < 500:
        return jsonify({"error": "Dish name, category, and minimum price of ₹5 are required."}), 400

    food_id = f"food_{uuid.uuid4().hex[:8]}"
    new_item = {
        "food_id": food_id,
        "restaurant_id": rest["restaurant_id"],
        "food_name": food_name,
        "category": category,
        "price_paise": price_paise,
        "is_veg": is_veg,
        "description": description or f"Freshly prepared {food_name} at {rest['restaurant_name']}.",
        "image_url": image_url or f"/dish-art/{food_id}.svg",
        "availability": bool(payload.get("availability", True)),
    }
    store.create_food_item(new_item)
    return jsonify({"message": "Dish added to menu.", "item": new_item}), 201


@app.route("/api/restaurant/food/<food_id>", methods=["PUT"])
@role_required("restaurant", is_api=True)
def api_edit_food_item(food_id: str):
    user = current_user()
    rest = store.get_restaurant_by_owner(user["user_id"])
    existing = store.get_food_item(food_id)
    if not rest or not existing or existing.get("restaurant_id") != rest["restaurant_id"]:
        return jsonify({"error": "Food item not found or access denied."}), 404

    payload = request.get_json(silent=True) or {}
    updates = {}
    if "food_name" in payload and len(payload["food_name"].strip()) >= 2:
        updates["food_name"] = payload["food_name"].strip()
    if "category" in payload and payload["category"].strip():
        updates["category"] = payload["category"].strip()
    if "description" in payload:
        updates["description"] = payload["description"].strip()
    if "image_url" in payload and payload["image_url"].strip():
        updates["image_url"] = payload["image_url"].strip()
    if "is_veg" in payload:
        updates["is_veg"] = bool(payload["is_veg"])
    if "price_paise" in payload or "price_rupees" in payload:
        try:
            if "price_paise" in payload:
                price_paise = int(payload["price_paise"])
            else:
                price_paise = int(round(float(payload["price_rupees"]) * 100))
            if price_paise < 500:
                return jsonify({"error": "Minimum dish price is ₹5."}), 400
            updates["price_paise"] = price_paise
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid ₹ price value."}), 400
    if "availability" in payload:
        updates["availability"] = bool(payload["availability"])

    updated = store.update_food_item(food_id, updates)
    return jsonify({"message": "Dish updated.", "item": updated})


@app.route("/api/restaurant/food/<food_id>", methods=["DELETE"])
@role_required("restaurant", is_api=True)
def api_delete_food_item(food_id: str):
    user = current_user()
    rest = store.get_restaurant_by_owner(user["user_id"])
    existing = store.get_food_item(food_id)
    if not rest or not existing or existing.get("restaurant_id") != rest["restaurant_id"]:
        return jsonify({"error": "Food item not found or access denied."}), 404

    store.delete_food_item(food_id)
    return jsonify({"message": "Dish deleted."})


# ---------------------------------------------------------------------------
# REST API Endpoints: Shopping Cart & INR Billing Summary
# ---------------------------------------------------------------------------
def _build_cart_response(promo_code: str = ""):
    raw_cart = session.get("cart", [])
    enriched = []
    subtotal_paise = 0
    for entry in raw_cart:
        item = store.get_food_item(entry["food_id"])
        if not item:
            continue
        qty = max(1, int(entry.get("quantity", 1)))
        price_paise = int(item.get("price_paise", 0))
        line_paise = price_paise * qty
        subtotal_paise += line_paise
        rest = store.get_restaurant(item["restaurant_id"]) or {}
        enriched.append(
            {
                "food_id": item["food_id"],
                "food_name": item["food_name"],
                "restaurant_id": item["restaurant_id"],
                "restaurant_name": rest.get("restaurant_name", "Partner Kitchen"),
                "price_paise": price_paise,
                "price_formatted": format_inr(price_paise),
                "quantity": qty,
                "line_paise": line_paise,
                "line_formatted": format_inr(line_paise),
                "image_url": item.get("image_url", f"/dish-art/{item['food_id']}.svg"),
            }
        )

    delivery_fee_paise = 3000 if enriched else 0  # ₹30
    platform_fee_paise = 500 if enriched else 0   # ₹5
    code = (promo_code or session.get("promo_code") or "").strip().upper()
    discount_paise = 5000 if (code == "FOODORA50" and subtotal_paise >= 24900) else 0
    total_paise = max(0, subtotal_paise + delivery_fee_paise + platform_fee_paise - discount_paise)

    return {
        "items": enriched,
        "count": sum(i["quantity"] for i in enriched),
        "subtotal_paise": subtotal_paise,
        "delivery_fee_paise": delivery_fee_paise,
        "platform_fee_paise": platform_fee_paise,
        "discount_paise": discount_paise,
        "total_paise": total_paise,
        "subtotal_formatted": format_inr(subtotal_paise),
        "delivery_fee_formatted": format_inr(delivery_fee_paise),
        "platform_fee_formatted": format_inr(platform_fee_paise),
        "discount_formatted": format_inr(discount_paise),
        "total_formatted": format_inr(total_paise),
        "promo_code": code if discount_paise > 0 else "",
    }


@app.route("/api/cart", methods=["GET"])
@role_required("customer", is_api=True)
def api_get_cart():
    return jsonify(_build_cart_response())


@app.route("/api/cart/promo", methods=["POST"])
@role_required("customer", is_api=True)
def api_apply_promo():
    payload = request.get_json(silent=True) or {}
    code = (payload.get("promo_code") or "").strip().upper()
    summary = _build_cart_response(code)
    if code != "FOODORA50":
        return jsonify({"error": "Invalid coupon. Use FOODORA50 for ₹50 off on ₹249+."}), 400
    if summary["subtotal_paise"] < 24900:
        return jsonify({"error": "Add items worth ₹249 or more to apply FOODORA50."}), 400
    session["promo_code"] = code
    return jsonify({"message": "FOODORA50 applied (₹50 saved).", "cart": summary})


@app.route("/api/cart/add", methods=["POST"])
@role_required("customer", is_api=True)
def api_add_to_cart():
    payload = request.get_json(silent=True) or {}
    food_id = (payload.get("food_id") or "").strip()
    qty = max(1, int(payload.get("quantity", 1)))

    item = store.get_food_item(food_id)
    if not item or not item.get("availability", True):
        return jsonify({"error": "This dish is currently unavailable."}), 400

    cart = session.get("cart", [])
    if cart:
        first_item = store.get_food_item(cart[0]["food_id"])
        if first_item and first_item["restaurant_id"] != item["restaurant_id"]:
            if not payload.get("replace_cart"):
                return (
                    jsonify(
                        {
                            "error": "Your cart has dishes from another restaurant. Clear cart to switch kitchens?",
                            "requires_replace": True,
                        }
                    ),
                    409,
                )
            cart = []

    found = False
    for entry in cart:
        if entry["food_id"] == food_id:
            entry["quantity"] += qty
            found = True
            break
    if not found:
        cart.append({"food_id": food_id, "quantity": qty})

    session["cart"] = cart
    session.modified = True
    return jsonify({"message": f"Added {item['food_name']} to cart.", "cart": _build_cart_response()})


@app.route("/api/cart/update", methods=["PUT"])
@role_required("customer", is_api=True)
def api_update_cart():
    payload = request.get_json(silent=True) or {}
    food_id = (payload.get("food_id") or "").strip()
    try:
        quantity = int(payload.get("quantity", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid quantity."}), 400

    cart = session.get("cart", [])
    if quantity <= 0:
        cart = [e for e in cart if e["food_id"] != food_id]
    else:
        for entry in cart:
            if entry["food_id"] == food_id:
                entry["quantity"] = quantity
                break

    session["cart"] = cart
    session.modified = True
    return jsonify({"message": "Cart updated.", "cart": _build_cart_response()})


@app.route("/api/cart/remove/<food_id>", methods=["DELETE"])
@role_required("customer", is_api=True)
def api_remove_from_cart(food_id: str):
    cart = [e for e in session.get("cart", []) if e["food_id"] != food_id]
    session["cart"] = cart
    session.modified = True
    return jsonify({"message": "Item removed.", "cart": _build_cart_response()})


# ---------------------------------------------------------------------------
# REST API Endpoints: INR Payment Gateway (UPI & Stripe Test Card)
# ---------------------------------------------------------------------------
@app.route("/api/payments/create-intent", methods=["POST"])
@role_required("customer", is_api=True)
def api_create_payment_intent():
    payload = request.get_json(silent=True) or {}
    method = (payload.get("payment_method") or "upi").strip().lower()

    cart_summary = _build_cart_response()
    if not cart_summary["items"]:
        return jsonify({"error": "Your cart is empty."}), 400

    total_paise = cart_summary["total_paise"]

    if method == "upi":
        upi_id = (payload.get("upi_id") or "").strip()
        if "@" not in upi_id or len(upi_id) < 5:
            return jsonify({"error": "Enter a valid UPI ID (e.g., karthik@okaxis)."}), 400
        mock_tx_id = f"pay_upi_test_{uuid.uuid4().hex[:14]}"
        return jsonify(
            {
                "transaction_id": mock_tx_id,
                "amount_paise": total_paise,
                "amount_formatted": format_inr(total_paise),
                "payment_method": f"UPI ({upi_id})",
                "payment_status": "Paid",
                "gateway_mode": "upi_test_mock",
            }
        )

    card_number = re.sub(r"\s+", "", str(payload.get("card_number") or ""))
    expiry = (payload.get("expiry") or "").strip()
    cvc = (payload.get("cvc") or "").strip()

    if len(card_number) < 12 or not card_number.isdigit():
        return jsonify({"error": "Enter a valid 16-digit test card number (e.g., 4242 4242 4242 4242)."}), 400
    if not re.match(r"^\d{2}/\d{2}$", expiry):
        return jsonify({"error": "Enter card expiry in MM/YY format."}), 400
    if len(cvc) < 3 or not cvc.isdigit():
        return jsonify({"error": "Enter a valid 3- or 4-digit CVC."}), 400

    if stripe_sdk and STRIPE_SECRET_KEY and "your_stripe" not in STRIPE_SECRET_KEY:
        try:
            stripe_sdk.api_key = STRIPE_SECRET_KEY
            intent = stripe_sdk.PaymentIntent.create(
                amount=total_paise,
                currency="inr",
                payment_method_types=["card"],
                metadata={"platform": "FOODORA India"},
            )
            return jsonify(
                {
                    "transaction_id": intent.id,
                    "client_secret": intent.client_secret,
                    "amount_paise": total_paise,
                    "amount_formatted": format_inr(total_paise),
                    "payment_method": f"Card •••• {card_number[-4:]}",
                    "payment_status": "Paid",
                    "gateway_mode": "stripe_test_api",
                }
            )
        except Exception as exc:
            return jsonify({"error": f"Payment gateway error: {str(exc)}"}), 400

    mock_tx_id = f"pay_in_test_{uuid.uuid4().hex[:14]}"
    return jsonify(
        {
            "transaction_id": mock_tx_id,
            "client_secret": f"{mock_tx_id}_secret_{uuid.uuid4().hex[:10]}",
            "amount_paise": total_paise,
            "amount_formatted": format_inr(total_paise),
            "payment_method": f"Test Card •••• {card_number[-4:]}",
            "payment_status": "Paid",
            "gateway_mode": "stripe_test_mock",
        }
    )


# ---------------------------------------------------------------------------
# REST API Endpoints: Orders, Indian PIN Validation, GPS & SNS Workflow
# ---------------------------------------------------------------------------
@app.route("/api/orders", methods=["POST"])
@role_required("customer", is_api=True)
def api_place_order():
    user = current_user()
    payload = request.get_json(silent=True) or {}
    address_details = payload.get("address_details") or {}
    transaction_id = (payload.get("transaction_id") or "").strip()
    payment_method = (payload.get("payment_method") or "UPI / Test Card").strip()

    if address_details:
        house_no = (address_details.get("house_no") or "").strip()
        street = (address_details.get("street") or "").strip()
        area = (address_details.get("area") or "").strip()
        city = (address_details.get("city") or "Tirupati").strip()
        state_name = (address_details.get("state") or city_meta(city)["state"]).strip()
        pincode = (address_details.get("pincode") or "").strip()
        landmark = (address_details.get("landmark") or "").strip()

        if len(house_no) < 2 or len(street) < 2 or len(area) < 2:
            return jsonify({"error": "Please enter House/Flat No, Street Name, and Area."}), 400
        if not is_valid_indian_pin(pincode):
            return jsonify({"error": "Please enter a valid 6-digit Indian PIN code (e.g., 517501)."}), 400

        delivery_address = f"{house_no}, {street}, {area}, {city}, {state_name} - {pincode}"
        if landmark:
            delivery_address += f" ({landmark})"
        structured_addr = {
            "house_no": house_no,
            "street": street,
            "area": area,
            "city": city,
            "state": state_name,
            "pincode": pincode,
            "landmark": landmark,
        }
    else:
        delivery_address = (payload.get("delivery_address") or user.get("location") or "").strip()
        city = selected_city_name()
        structured_addr = user.get("address") or {}

    if len(delivery_address) < 5:
        return jsonify({"error": "Please enter a valid Indian delivery address."}), 400
    if not transaction_id:
        return jsonify({"error": "Payment transaction ID is required before placing an order."}), 400

    cart_summary = _build_cart_response()
    if not cart_summary["items"]:
        return jsonify({"error": "Your cart is empty."}), 400

    restaurant_id = cart_summary["items"][0]["restaurant_id"]
    restaurant = store.get_restaurant(restaurant_id) or {}
    order_id = f"ORD-IN-{uuid.uuid4().hex[:6].upper()}"

    coords = city_meta(city)
    rest_lat = round(coords["lat"] + 0.0085, 5)
    rest_lng = round(coords["lng"] + 0.0072, 5)
    cust_lat = round(coords["lat"] - 0.0062, 5)
    cust_lng = round(coords["lng"] - 0.0058, 5)

    order_record = {
        "order_id": order_id,
        "user_id": user["user_id"],
        "customer_name": user["name"],
        "restaurant_id": restaurant_id,
        "restaurant_name": restaurant.get("restaurant_name", "Partner Kitchen"),
        "food_items": [
            {
                "food_id": item["food_id"],
                "food_name": item["food_name"],
                "price_paise": item["price_paise"],
                "quantity": item["quantity"],
            }
            for item in cart_summary["items"]
        ],
        "subtotal_paise": cart_summary["subtotal_paise"],
        "delivery_fee_paise": cart_summary["delivery_fee_paise"],
        "platform_fee_paise": cart_summary["platform_fee_paise"],
        "discount_paise": cart_summary["discount_paise"],
        "total_paise": cart_summary["total_paise"],
        "transaction_id": transaction_id,
        "payment_status": "Paid",
        "payment_method": payment_method,
        "delivery_address": delivery_address,
        "address_details": structured_addr,
        "delivery_partner_id": "",
        "delivery_partner_name": "",
        "restaurant_lat": rest_lat,
        "restaurant_lng": rest_lng,
        "customer_lat": cust_lat,
        "customer_lng": cust_lng,
        "driver_lat": rest_lat,
        "driver_lng": rest_lng,
        "order_status": "Pending",
        "created_at": now_iso(),
    }

    store.create_order(order_record)
    session["cart"] = []
    session.pop("promo_code", None)
    session.modified = True

    store.create_and_publish_notification(
        user_id=user["user_id"],
        order_id=order_id,
        message=(
            f"Order {order_id} confirmed ({format_inr(order_record['total_paise'])}) via "
            f"{payment_method} (TX: {transaction_id}) at {order_record['restaurant_name']}."
        ),
        notification_type="Pending",
    )

    return jsonify({"message": "Payment verified and order placed.", "order": order_record}), 201


@app.route("/api/orders/<order_id>/location", methods=["PATCH"])
@role_required("delivery", is_api=True)
def api_update_order_gps(order_id: str):
    user = current_user()
    order = store.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if order.get("delivery_partner_id") not in ("", user["user_id"]):
        return jsonify({"error": "Order assigned to another delivery partner."}), 403

    payload = request.get_json(silent=True) or {}
    try:
        lat = float(payload.get("lat"))
        lng = float(payload.get("lng"))
    except (TypeError, ValueError):
        return jsonify({"error": "Valid latitude and longitude coordinates are required."}), 400

    updated = store.update_order(order_id, {"driver_lat": round(lat, 6), "driver_lng": round(lng, 6)})
    return jsonify({"message": "GPS coordinates updated.", "order": updated})


@app.route("/api/orders", methods=["GET"])
@login_required(is_api=True)
def api_list_orders():
    user = current_user()
    role = user["role"]
    if role == "customer":
        orders = store.list_orders_by_user(user["user_id"])
    elif role == "restaurant":
        rest = store.get_restaurant_by_owner(user["user_id"])
        orders = store.list_orders_by_restaurant(rest["restaurant_id"]) if rest else []
    else:
        orders = store.list_orders_for_delivery(user["user_id"])
    return jsonify({"orders": orders})


@app.route("/api/orders/<order_id>/status", methods=["PATCH"])
@login_required(is_api=True)
def api_update_order_status(order_id: str):
    user = current_user()
    order = store.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404

    payload = request.get_json(silent=True) or {}
    new_status = (payload.get("order_status") or "").strip()
    if new_status not in VALID_ORDER_STATUSES:
        return jsonify({"error": "Invalid order status."}), 400

    role = user["role"]
    updates = {"order_status": new_status}

    if role == "restaurant":
        rest = store.get_restaurant_by_owner(user["user_id"])
        if not rest or rest["restaurant_id"] != order["restaurant_id"]:
            return jsonify({"error": "Forbidden: order belongs to another restaurant."}), 403
        allowed = {"Accepted", "Preparing", "Ready for Pickup", "Cancelled"}
        if new_status not in allowed:
            return jsonify({"error": f"Restaurant cannot set status to {new_status}."}), 400

        if new_status == "Accepted" and not order.get("delivery_partner_id"):
            partners = store.list_available_delivery_partners()
            if partners:
                chosen = partners[0]
                updates["delivery_partner_id"] = chosen["delivery_partner_id"]
                updates["delivery_partner_name"] = chosen["name"]
                store.update_delivery_partner(chosen["delivery_partner_id"], {"active_order_id": order_id})

    elif role == "delivery":
        if order.get("delivery_partner_id") not in ("", user["user_id"]):
            return jsonify({"error": "Order is assigned to another delivery partner."}), 403
        allowed = {"Out for Delivery", "Delivered"}
        if new_status not in allowed:
            return jsonify({"error": f"Delivery partner cannot set status to {new_status}."}), 400
        updates["delivery_partner_id"] = user["user_id"]
        updates["delivery_partner_name"] = user["name"]
        if new_status == "Delivered":
            store.update_delivery_partner(user["user_id"], {"active_order_id": ""})

    elif role == "customer":
        if order["user_id"] != user["user_id"] or new_status != "Cancelled":
            return jsonify({"error": "Customers can only cancel their own pending orders."}), 403
        if order["order_status"] != "Pending":
            return jsonify({"error": "Only pending orders can be cancelled."}), 400

    updated = store.update_order(order_id, updates)

    status_messages = {
        "Accepted": f"Great news! {order['restaurant_name']} accepted your order {order_id}.",
        "Preparing": f"Kitchen is preparing your Indian meal for order {order_id}.",
        "Ready for Pickup": f"Order {order_id} is packed and ready for pickup.",
        "Out for Delivery": f"Order {order_id} is out for delivery with {updated.get('delivery_partner_name', 'your delivery partner')}!",
        "Delivered": f"Order {order_id} ({format_inr(order.get('total_paise', 0))}) delivered to {order['delivery_address']}.",
        "Cancelled": f"Order {order_id} was cancelled.",
    }
    if new_status in status_messages:
        store.create_and_publish_notification(
            user_id=order["user_id"],
            order_id=order_id,
            message=status_messages[new_status],
            notification_type=new_status,
        )

    return jsonify({"message": f"Order status updated to {new_status}.", "order": updated})


# ---------------------------------------------------------------------------
# REST API Endpoints: Delivery Partner & Notifications
# ---------------------------------------------------------------------------
@app.route("/api/delivery/dashboard", methods=["GET"])
@role_required("delivery", is_api=True)
def api_delivery_dashboard():
    user = current_user()
    partner = store.get_delivery_partner(user["user_id"])
    orders = store.list_orders_for_delivery(user["user_id"])
    return jsonify({"partner": partner, "orders": orders})


@app.route("/api/delivery/orders/<order_id>/accept", methods=["POST"])
@role_required("delivery", is_api=True)
def api_delivery_accept_order(order_id: str):
    user = current_user()
    order = store.get_order(order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if order.get("delivery_partner_id") and order["delivery_partner_id"] != user["user_id"]:
        return jsonify({"error": "Order already claimed by another partner."}), 409

    updated = store.update_order(
        order_id,
        {
            "delivery_partner_id": user["user_id"],
            "delivery_partner_name": user["name"],
        },
    )
    store.update_delivery_partner(user["user_id"], {"active_order_id": order_id})
    return jsonify({"message": f"Delivery assignment accepted for {order_id}.", "order": updated})


@app.route("/api/delivery/availability", methods=["PATCH"])
@role_required("delivery", is_api=True)
def api_delivery_availability():
    user = current_user()
    payload = request.get_json(silent=True) or {}
    available = bool(payload.get("availability", True))
    partner = store.update_delivery_partner(user["user_id"], {"availability": available})
    return jsonify({"message": "Availability updated.", "partner": partner})


@app.route("/api/notifications", methods=["GET"])
@login_required(is_api=True)
def api_get_notifications():
    user = current_user()
    return jsonify({"notifications": store.list_notifications_by_user(user["user_id"])})


@app.route("/api/notifications/<notification_id>/read", methods=["PATCH"])
@login_required(is_api=True)
def api_mark_notification_read(notification_id: str):
    user = current_user()
    ok = store.mark_notification_read(notification_id, user["user_id"])
    if not ok:
        return jsonify({"error": "Notification not found."}), 404
    return jsonify({"message": "Notification marked as read."})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    debug_mode = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
