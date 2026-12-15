# BloodBridge — Cloud Blood Bank Management System

BloodBridge is a centralized web-based blood bank management system built with **Python Flask** and **AWS Cloud Services** to connect **administrators**, **blood donors**, and **recipients** in real time.

---

## 1. System Architecture

```text
+-------------------+       HTTPS (443)       +-----------------------------------+
|  Donor /          | ----------------------> |  Amazon EC2 Instance              |
|  Recipient /      |                         |  +-----------------------------+  |
|  Admin Browser    | <---------------------- |  | Nginx HTTPS Gateway         |  |
+-------------------+                         |  +--------------+--------------+  |
                                              |                 | HTTP (127.0.0.1:5000)
                                              |                 v                 |
                                              |  +-----------------------------+  |
                                              |  | Gunicorn + Flask (app.py)   |  |
                                              |  | Boto3 SDK + IAM Role        |  |
                                              |  +------+---------------+------+  |
                                              +---------|---------------|---------+
                                                        |               |
                                        +---------------+               +---------------+
                                        v                                               v
                        +-------------------------------+               +-------------------------------+
                        |       Amazon DynamoDB         |               |          Amazon SNS           |
                        | - BloodBridge_Users           |               | - Emergency Blood Appeals     |
                        | - BloodBridge_Inventory       |               | - Low-Stock Threshold Alerts  |
                        | - BloodBridge_BloodRequests   |               | - Email Donor Subscriptions   |
                        | - BloodBridge_DonorSchedules  |               +-------------------------------+
                        +-------------------------------+
```

### Core Capabilities
- **User Registration, Login & Profile Management**: Supports `donor`, `recipient`, and `admin` accounts with salted password hashing (`Werkzeug`) and editable profiles.
- **Donor Search & Compatibility Directory (`/donors`)**: Search donors by exact or ABO/Rh-compatible blood group, city, availability, and 56-day cooldown eligibility, with full Admin Add/Edit/Delete CRUD.
- **Blood Bank Inventory Tracking (`/inventory`)**: Tracks all 8 blood groups (`A+`, `A-`, `B+`, `B-`, `AB+`, `AB-`, `O+`, `O-`) with quick `+1`/`-1` adjustments, threshold editing, and automatic low-stock alerts.
- **Blood Requests, Automatic Matching & Tracking (`/requests`, `/requests/<id>`)**: Recipients/hospitals submit requests with automatic ABO/Rh donor scoring (`Exact Match` + city + availability + eligibility), full Edit/Delete CRUD, 4-stage tracking stepper, and audit timeline.
- **Advanced Appointment Scheduling (`/schedules`)**: Supports donation types (`Whole Blood`, `Platelets`, `Double Red Cells`, `Plasma`), eligibility checklist, double-booking conflict guard, rescheduling, check-in, and completion (`+1` inventory unit + donor history update).
- **Emergency Notifications (Amazon SNS)**: Publishes alerts on `Urgent`/`Emergency` requests, auto-matches, and low-stock events.
- **Seamless Storage Modes (`BLOODBRIDGE_STORAGE=auto|aws|local`)**: Automatically uses Amazon DynamoDB + SNS when AWS credentials/tables are present, or persists cleanly to `bloodbridge_data.json` locally with predefined sample donors, requests, inventory, and schedules.

---

## 2. Folder Structure

```text
bloodbridge-flask/
├── app.py                  # All Python Flask routes & Boto3 AWS logic
├── requirements.txt        # Python dependencies (Flask, boto3, Gunicorn, etc.)
├── .env.example            # Environment variable template
├── README.md               # Complete documentation, AWS setup & Master Prompt
└── templates/              # All HTML files (CSS & JS embedded inside HTML)
    ├── base.html           # Shared responsive red-and-white layout, CSS & modal JS
    ├── index.html          # Public landing page & live blood stock summary
    ├── login.html          # Sign-in page with password toggle & sample account fill
    ├── register.html       # Multi-role registration with donor eligibility fields
    ├── profile.html        # User profile editor & blood compatibility summary
    ├── dashboard.html      # Role-adaptive command center, charts & SNS controls
    ├── donors.html         # Donor search, compatibility directory & full CRUD
    ├── inventory.html      # 8-group stock tracker, +/- adjustments & threshold alerts
    ├── requests.html       # Blood request CRUD, live filters & quick ID tracking
    ├── request_detail.html # 4-stage tracking timeline & automatic donor matching
    └── schedules.html      # Advanced appointment booking, rescheduling & check-in
```

> **Note:** No `static/` directory is used. All styling and client-side interactivity live inside `<style>` and `<script>` tags within the HTML files in `templates/`.

---

## 3. Master Prompt for Google Antigravity

Copy and reuse the prompt below in Google Antigravity to generate or regenerate the BloodBridge application:

```text
Build a complete, beginner-friendly, production-ready web application named "BloodBridge" — a centralized Blood Bank Management System connecting administrators, blood donors, and recipients.

Technical Requirements:
1. Backend: Python Flask with all Python backend code inside a single `app.py` file.
2. Frontend: Modern, attractive, responsive HTML5/CSS3/JavaScript UI. Keep ALL HTML files inside a single `templates/` folder (`base.html`, `index.html`, `login.html`, `register.html`, `dashboard.html`, `inventory.html`, `requests.html`, `schedules.html`). Embed all CSS and JavaScript inside the HTML files. Do NOT create a `static/` folder.
3. AWS Integration via Boto3:
   - Amazon DynamoDB: Connect `BloodBridge_Users` (PK: `email`), `BloodBridge_Inventory` (PK: `blood_group`), `BloodBridge_BloodRequests` (PK: `request_id`), and `BloodBridge_DonorSchedules` (PK: `schedule_id`).
   - Amazon SNS: Publish emergency/urgent blood request alerts, low-stock threshold alerts, admin emergency broadcasts, and allow users to subscribe their email to the SNS topic.
   - AWS IAM: Use the default Boto3 credential provider chain (EC2 IAM Role / Instance Profile) with zero hardcoded AWS keys, and display STS caller identity on the admin dashboard.
   - Amazon EC2 Deployment Support: Include `werkzeug.middleware.proxy_fix.ProxyFix` for Nginx HTTPS gateway headers, a `/health` endpoint, `gunicorn` in `requirements.txt`, and complete EC2 + Nginx HTTPS setup documentation.
4. Core Workflows:
   - Registration and login with hashed passwords and role-based access (`admin`, `donor`, `recipient`).
   - Live inventory management for all 8 blood groups with seeding and threshold alerts.
   - Blood request submission, live filtering, approval, and fulfillment (auto-deducting stock).
   - Donor appointment booking and completion (auto-incrementing stock by +1 unit).
5. Documentation: Provide full architecture documentation, DynamoDB schema details, manual AWS Console creation instructions, IAM policy JSON, and deployment steps in `README.md`.
```

---

## 4. DynamoDB Database Design & Manual AWS Console Guide

### Table Overview

| Table Name | Partition Key (Type) | Sort Key | Key Attributes |
| :--- | :--- | :--- | :--- |
| `BloodBridge_Users` | `email` (`String`) | None | `user_id`, `full_name`, `password_hash`, `role`, `blood_group`, `phone`, `city`, `is_available`, `created_at` |
| `BloodBridge_Inventory` | `blood_group` (`String`) | None | `units_available`, `min_threshold`, `last_updated`, `updated_by` |
| `BloodBridge_BloodRequests` | `request_id` (`String`) | None | `recipient_email`, `recipient_name`, `blood_group`, `units_needed`, `urgency`, `hospital_name`, `city`, `contact_phone`, `status`, `notes`, `created_at`, `updated_at` |
| `BloodBridge_DonorSchedules` | `schedule_id` (`String`) | None | `donor_email`, `donor_name`, `blood_group`, `donation_date`, `time_slot`, `center_name`, `city`, `status`, `notes`, `created_at` |

### Step-by-Step: Creating the Tables Manually in AWS Console

1. Sign in to the **AWS Management Console** and choose your target region (e.g., `us-east-1` — must match `AWS_REGION` in `.env`).
2. Search for **DynamoDB** and open **Tables** -> **Create table**.
3. Create each of the 4 tables using the exact details below:
   - **Table 1:**
     - **Table name:** `BloodBridge_Users`
     - **Partition key:** `email` (Data type: **String**)
     - **Table settings:** Default settings (On-demand or Free Tier Provisioned) -> **Create table**.
   - **Table 2:**
     - **Table name:** `BloodBridge_Inventory`
     - **Partition key:** `blood_group` (Data type: **String**)
     - **Table settings:** Default settings -> **Create table**.
   - **Table 3:**
     - **Table name:** `BloodBridge_BloodRequests`
     - **Partition key:** `request_id` (Data type: **String**)
     - **Table settings:** Default settings -> **Create table**.
   - **Table 4:**
     - **Table name:** `BloodBridge_DonorSchedules`
     - **Partition key:** `schedule_id` (Data type: **String**)
     - **Table settings:** Default settings -> **Create table**.
4. Wait until all 4 tables show status **Active**.
5. Once logged into BloodBridge as an **Administrator**, open **Inventory** and click **Seed Missing Blood Groups** to populate all 8 blood groups (`A+` through `O-`) into `BloodBridge_Inventory`.

---

## 5. Amazon SNS Setup Guide

1. In the AWS Console, open **Simple Notification Service (SNS)** -> **Topics** -> **Create topic**.
2. Select **Standard** type and name it `BloodBridge-Emergency-Alerts`.
3. Click **Create topic** and copy its **ARN** (for example: `arn:aws:sns:us-east-1:123456789012:BloodBridge-Emergency-Alerts`).
4. Paste that ARN into `SNS_TOPIC_ARN` inside your `.env` file.
5. (Optional) Create an **Email** subscription directly in AWS Console (or use the **Subscribe to SNS Alerts** button inside the BloodBridge Dashboard) and confirm the subscription link sent to your inbox.

---

## 6. AWS IAM Role & Policy Setup

Never store `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in `app.py` when running on EC2. Attach an IAM Role to your EC2 instance instead.

1. Open **IAM** -> **Policies** -> **Create policy** -> **JSON**, and paste:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "BloodBridgeDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:Scan",
        "dynamodb:Query"
      ],
      "Resource": [
        "arn:aws:dynamodb:*:*:table/BloodBridge_Users",
        "arn:aws:dynamodb:*:*:table/BloodBridge_Inventory",
        "arn:aws:dynamodb:*:*:table/BloodBridge_BloodRequests",
        "arn:aws:dynamodb:*:*:table/BloodBridge_DonorSchedules"
      ]
    },
    {
      "Sid": "BloodBridgeSNSAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:Subscribe"
      ],
      "Resource": "arn:aws:sns:*:*:BloodBridge-Emergency-Alerts"
    }
  ]
}
```

2. Name the policy `BloodBridgeAppPolicy`.
3. Open **IAM** -> **Roles** -> **Create role**:
   - **Trusted entity type:** AWS service
   - **Use case:** **EC2**
   - Attach `BloodBridgeAppPolicy`
   - Name the role `BloodBridgeEC2Role`.
4. In **EC2** -> **Instances**, select your instance -> **Actions** -> **Security** -> **Modify IAM role** -> attach `BloodBridgeEC2Role`.

---

## 7. Running Locally

### Option A: Out-of-the-Box Local Mode (Persistent JSON Storage)
By default (`BLOODBRIDGE_STORAGE=auto`), if AWS credentials/tables are not configured yet, BloodBridge automatically persists all donors, inventory, requests, and schedules to `bloodbridge_data.json` with predefined sample data:
```powershell
python -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
.\venv\Scripts\python.exe app.py
```
Open `http://127.0.0.1:5000/login` and click any sample account button (`admin@bloodbridge.org` / `Admin@123`, `donor@bloodbridge.org` / `Donor@123`, `recipient@bloodbridge.org` / `Recipient@123`).

### Option B: Connected to Real AWS (DynamoDB & SNS)
1. Configure local AWS credentials (`aws configure`) or EC2 IAM Role.
2. Create the 4 DynamoDB tables and SNS topic described above.
3. Copy `.env.example` to `.env` and set `BLOODBRIDGE_STORAGE=aws`, `AWS_REGION`, `SNS_TOPIC_ARN`, and `SECRET_KEY`.
4. Start Flask (`python app.py`).

---

## 8. Amazon EC2 & Nginx HTTPS Gateway Deployment

1. **Launch EC2 Instance**: Ubuntu 22.04/24.04 LTS (`t3.micro` or `t3.small`), Security Group allowing ports `22` (SSH), `80` (HTTP), and `443` (HTTPS). Attach `BloodBridgeEC2Role`.
2. **Install System Packages**:
   ```bash
   sudo apt update && sudo apt install -y python3-pip python3-venv nginx certbot python3-certbot-nginx
   ```
3. **Deploy Application**:
   ```bash
   cd /opt
   sudo git clone <your-repo-url> bloodbridge
   sudo chown -R $USER:$USER /opt/bloodbridge
   cd /opt/bloodbridge
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env
   # Edit .env: set SECRET_KEY, AWS_REGION, SNS_TOPIC_ARN, BLOODBRIDGE_STORAGE=aws
   ```
4. **Create Systemd Service (`/etc/systemd/system/bloodbridge.service`)**:
   ```ini
   [Unit]
   Description=BloodBridge Gunicorn Service
   After=network.target

   [Service]
   User=ubuntu
   WorkingDirectory=/opt/bloodbridge
   EnvironmentFile=/opt/bloodbridge/.env
   ExecStart=/opt/bloodbridge/venv/bin/gunicorn --workers 3 --bind 127.0.0.1:5000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```
   Enable and start it:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now bloodbridge
   ```
5. **Configure Nginx Reverse Proxy (`/etc/nginx/sites-available/bloodbridge`)**:
   ```nginx
   server {
       listen 80;
       server_name your-domain.com;

       location / {
           proxy_pass http://127.0.0.1:5000;
           proxy_set_header Host $host;
           proxy_set_header X-Real-IP $remote_addr;
           proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
           proxy_set_header X-Forwarded-Proto $scheme;
       }
   }
   ```
   Enable site and issue HTTPS certificate:
   ```bash
   sudo ln -s /etc/nginx/sites-available/bloodbridge /etc/nginx/sites-enabled/
   sudo nginx -t && sudo systemctl reload nginx
   sudo certbot --nginx -d your-domain.com
   ```
   *(If you do not have a domain name yet, you can generate a self-signed TLS certificate with `openssl` and listen on `443 ssl` in Nginx so traffic remains encrypted over HTTPS.)*
