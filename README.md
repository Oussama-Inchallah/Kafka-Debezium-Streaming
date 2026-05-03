# 📊 Kafka & Debezium Streaming

## 📌 Overview

**Kafka-Debezium-Streaming** is a real-time data engineering project that demonstrates how to build streaming pipelines from multiple data sources using modern tools:

* **PostgreSQL** → Source database
* **Debezium** → Change Data Capture (CDC)
* **Apache Kafka** → Streaming platform
* **Python (Producer & Consumer)** → Data ingestion & processing
* **Docker Compose** → Service orchestration

---

## 🧠 Architecture

### 🔹 Use Case 1: Weather API Pipeline

API → Kafka Producer → Kafka Topic → Python Consumer → CSV

### 🔹 Use Case 2: CDC Pipeline (Debezium)

PostgreSQL → Debezium → Kafka → Python Consumer → CSV

**Together**, these pipelines illustrate how Kafka can handle both:

* event-driven ingestion (API data)
* database change streams (CDC)

---

## 📁 Project Structure

```text
.
├── docker-compose.yml
├── requirements.txt
├── .env
│
├── producer/
│   └── producer-api.py
│
├── consumer/
│   ├── consumer-weather.py
│   └── consumer-cdc.py
│
├── debezium/
│   └── register-postgres.json
│
├── create_table.sql
├── insert.sql
├── .gitignore
└── README.md
```

---

## ⚙️ Setup

### 1️⃣ Install dependencies

```bash
pip install -r requirements.txt
```

### 2️⃣ Configure environment

Update your `.env` file with:

```bash
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
POSTGRES_DB=your_db
API_KEY=your_api_key
```

### 3️⃣ Start infrastructure

```bash
docker compose up -d
```

---

# 🌦️ Use Case 1 — Weather Streaming Pipeline

### ▶️ Start Producer (API → Kafka)

```bash
python ./producer/producer-api.py
```

* Produces weather data every **10 seconds**

### ▶️ Start Consumer (Kafka → CSV)

```bash
python ./consumer/consumer-weather.py
```

* Consumes data every **30 seconds**
* Saves results into a CSV file

---

# 🔄 Use Case 2 — CDC Pipeline with Debezium

## 🧱 Step 1 — Create PostgreSQL table

```bash
docker cp sql/create_table.sql postgres:/create_table.sql
docker exec -it postgres psql -U postgres -d postgres -f /create_table.sql
```

## 🔌 Step 2 — Register Debezium Connector

Update credentials inside:

```text
debezium/register-postgres.json
```

Then run:

```bash
curl -i -X POST -H "Accept:application/json" -H  "Content-Type:application/json" http://localhost:8093/connectors/ -d @debezium/register-postgres.json
```

## ▶️ Step 3 — Start CDC Consumer

```bash
python ./consumer/consumer-cdc.py
```

* Consumes database changes every **30 seconds**
* Saves results into CSV


## ➕ Step 4 — Insert new data (trigger CDC)

```bash
docker cp sql/insert.sql postgres:/insert.sql
docker exec -it postgres psql -U postgres -d postgres -f /insert.sql
```

---

# 🌐 Monitoring & UI

* 📊 Kafka Control Center:
  http://localhost:9021

* 🔍 Debezium UI:
  http://localhost:8080

---

# 🛑 Stop the project

```bash
docker compose down -v
```

---

# 🧠 Key Concepts Demonstrated

* Kafka topics & partitions
* Producer / Consumer pattern
* Change Data Capture (CDC) with Debezium
* Docker-based data pipeline orchestration
* Real-time streaming vs batch ingestion

---

## 📨 Contact

[LinkedIn](https://www.linkedin.com/in/oussama-inchallah/)