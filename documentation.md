# FOODORA — Technical & AWS Cloud Deployment Documentation

## 1. Architecture Overview
- **Frontend**: Responsive HTML5 + CSS3 3D hover transforms + Three.js WebGL 3D Indian Thali/Burger + Leaflet.js live OpenStreetMap GPS tracking. All templates reside in `templates/` with inline `<style>` and `<script>` (no `static/` folder).
- **Backend**: Python Flask (`app.py`) with Werkzeug password hashing, HTTP-only session cookies, and Role-Based Access Control (`customer`, `restaurant`, `delivery`).
- **Currency & Address Standards**:
  - Monetary values are stored as **integer paise** (`price_paise`, `subtotal_paise`, `delivery_fee_paise = 3000`, `platform_fee_paise = 500`, `discount_paise`, `total_paise`) to prevent floating-point rounding bugs and formatted as `₹`.
  - Indian PIN codes are validated server-side and client-side with `^[1-9][0-9]{5}$`.

## 2. Amazon DynamoDB Table Design
1. **Users**: `user_id` (PK) — `name, email, password_hash, phone, role, location, address, created_at`
2. **Restaurants**: `restaurant_id` (PK) — `owner_id, restaurant_name, address, location, contact_number, cuisine, rating, delivery_time, status`
3. **FoodItems**: `food_id` (PK), GSI `restaurant_id-index` — `restaurant_id, food_name, category, price_paise, is_veg, description, image_url, availability`
4. **Orders**: `order_id` (PK), GSIs `user_id-index`, `restaurant_id-index`, `delivery_partner_id-index` — `user_id, restaurant_id, food_items, subtotal_paise, delivery_fee_paise, platform_fee_paise, discount_paise, total_paise, transaction_id, payment_method, payment_status, delivery_address, address_details, delivery_partner_id, restaurant_lat, restaurant_lng, customer_lat, customer_lng, driver_lat, driver_lng, order_status, created_at`
5. **DeliveryPartners**: `delivery_partner_id` (PK) — `name, phone, location, availability, active_order_id`
6. **Notifications**: `notification_id` (PK) — `user_id, order_id, message, notification_type, created_at, status`

## 3. AWS IAM Least-Privilege Policy (EC2 Instance Role)
Attach an IAM Role directly to the EC2 instance in `ap-south-1` (Mumbai) with zero hardcoded access keys:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "dynamodb:DescribeTable",
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:Scan"
      ],
      "Resource": [
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/Users",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/Restaurants",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/FoodItems",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/FoodItems/index/*",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/Orders",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/Orders/index/*",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/DeliveryPartners",
        "arn:aws:dynamodb:ap-south-1:<ACCOUNT_ID>:table/Notifications"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["sns:Publish"],
      "Resource": "arn:aws:sns:ap-south-1:<ACCOUNT_ID>:FoodoraOrderNotifications"
    }
  ]
}
```

## 4. Amazon EC2 Deployment & Security Group
- **Region**: `ap-south-1` (Mumbai)
- **Security Group**:
  - Inbound TCP `22` (SSH): Restricted to your admin IP
  - Inbound TCP `80` / `443`: `0.0.0.0/0` (HTTP/HTTPS via Nginx reverse proxy)
- **Production Run Command**:
```bash
gunicorn -w 4 -b 0.0.0.0:5000 app:app
```
