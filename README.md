# Pump Assignment -- Phase 1

This project sets up **Redpanda (Kafka-compatible streaming platform)**
and **Redpanda Console** using Docker Compose.\
It also creates the required topics for the assignment.

------------------------------------------------------------------------

## 🐳 Prerequisites

-   Docker & Docker Compose installed
-   Git (optional, if cloning from repo)

------------------------------------------------------------------------

## 🚀 Setup Instructions

1.  **Start Redpanda and Console**

``` bash
docker compose up -d
```

This will start: - **Redpanda broker** on ports `9092` (Kafka API) and
`9644` (Admin API) - **Redpanda Console** on port `8080` (UI to view
topics/messages)

------------------------------------------------------------------------

2.  **Verify containers are running**

``` bash
docker ps
```

You should see something like:

    CONTAINER ID   IMAGE                          STATUS          PORTS
    <id>           redpandadata/redpanda:latest   Up ...          9092,9644
    <id>           redpandadata/console:latest    Up ...          8080

------------------------------------------------------------------------

3.  **Create required topics**

``` bash
docker exec -it redpanda rpk topic create trade-data
docker exec -it redpanda rpk topic create rsi-data
```

------------------------------------------------------------------------

4.  **Verify topics**

``` bash
docker exec -it redpanda rpk topic list
```

Expected output:

    NAME        PARTITIONS  REPLICAS
    rsi-data    1           1
    trade-data  1           1

------------------------------------------------------------------------

5.  **Access Redpanda Console (UI)**\
    Open <http://localhost:8080> in your browser.\
    You can explore topics, partitions, and messages here.

------------------------------------------------------------------------

## 📂 Project Structure

    pump-assignment/
    │
    ├── docker-compose.yml   # Services definition
    └── README.md            # Setup & usage guide

------------------------------------------------------------------------

## ✅ Phase 1 Deliverables

-   Docker Compose file (`docker-compose.yml`)
-   Redpanda + Console running successfully
-   Topics created: `trade-data`, `rsi-data`
-   Verification via CLI (`rpk`) and Console UI



## phase 2
``` bash
cd producer
npm start
```


## phase 3
``` bash
cd rsi_service
cargo run
```

## rsi proxy
``` bash
cd rsi-proxy
node index.js
```