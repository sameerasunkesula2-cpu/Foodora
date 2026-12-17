# FOODORA — India's Smart Food Delivery Platform

A complete, interactive **3D Indian online food delivery platform** built with **Three.js**, **HTML5/CSS3/JS**, **Python Flask**, **Leaflet.js**, and **AWS Cloud Services (Amazon DynamoDB, Amazon SNS, AWS IAM, and Amazon EC2)**.

## Key Features
- **3D Interactive Homepage**: Three.js WebGL Indian Thali & Masala Burger models, CSS 3D tilt cards, warm orange & cream theme, and accessible reduced-motion support.
- **100% Indian Localization (₹ INR)**:
  - All prices stored as integer **paise** and displayed in Indian Rupees (`₹`) using Indian number formatting (`en-IN`).
  - Covers 10 Indian cities (`Tirupati`, `Rajampet`, `Nellore`, `Chennai`, `Hyderabad`, `Bengaluru`, `Vijayawada`, `Visakhapatnam`, `Mumbai`, `Delhi`) with searchable location selector.
  - Structured Indian delivery address (`House/Flat No`, `Street`, `Area`, `City`, `State`, `6-digit PIN Code`, `Landmark`) with regex validation (`^[1-9][0-9]{5}$`).
  - 8 Indian food categories (`South Indian`, `North Indian`, `Biryani`, `Chinese`, `Fast Food`, `Snacks`, `Desserts`, `Beverages`) and coupon `FOODORA50`.
- **Three Role-Based Dashboards**:
  - **Customer**: Browse 3D menu, manage cart, pay via UPI or Test Card, track live Leaflet.js GPS delivery route, receive Amazon SNS order alerts.
  - **Restaurant Partner**: INR Sales Dashboard, add/edit/delete menu dishes with `₹` pricing and photo upload, accept/prepare/dispatch orders.
  - **Delivery Partner**: Toggle availability, view Indian delivery addresses, broadcast simulated GPS coordinates on Leaflet.js map, mark delivered.
- **Zero `static/` Folder**: All 10 Flask HTML templates live inside `templates/` with inline `<style>` and `<script>` blocks.

## Quick Local Run (Flask Backend)
```bash
cd food_delivery_project
pip install -r requirements.txt
cp .env.example .env
python app.py
```
Open `http://localhost:5000`.

### Demo Accounts (Password: `Password123!`)
- **Customer**: `customer@foodora.in`
- **Restaurant Owner**: `restaurant@foodora.in`
- **Delivery Partner**: `delivery@foodora.in`
