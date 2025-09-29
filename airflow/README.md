# SportsWorldCentral Data Pipeline with Apache Airflow

This project demonstrates how to build a **live ETL pipeline** using **Apache Airflow**, **SQLite**, and **HTTP APIs**.  
It fetches sports-related data (Players, Leagues, Teams, Weeks, Performances, etc.) from an API and continuously updates a local database.  

The project is structured so each table (e.g., `player`, `league`, `team`, `performance`, `week`, etc.) has:
- A **DAG** that pulls data from the API on a schedule.
- An **upsert function** that inserts or updates records into the SQLite database.

---

## 🚀 Features
- Automated API calls via Airflow DAGs.
- Robust **upsert logic** (`INSERT ... ON CONFLICT DO UPDATE`) to avoid duplicate rows.
- Modular code: each table has its own DAG and shared upsert function.
- **Airflow UI integration** for triggering, scheduling, and monitoring tasks.
- Ready for extension to other databases (PostgreSQL, MySQL).

---

## 📂 Project Structure
.
├── dags/
│ ├── recurring_player_api_insert_update_dag.py
│ ├── recurring_league_api_insert_update_dag.py
│ ├── recurring_team_api_insert_update_dag.py
│ ├── recurring_week_api_insert_update_dag.py
│ ├── recurring_performance_api_insert_update_dag.py
│ └── ...
├── shared_functions.py
├── schema.sql
├── docker-compose.yaml
└── README.md

sql
Copy code

- `dags/`: Contains all Airflow DAG definitions (1 per table).
- `shared_functions.py`: Central file with `upsert_*` functions for inserting/updating SQLite tables.
- `schema.sql`: SQL schema for creating the required tables locally.
- `docker-compose.yaml`: Launches Airflow, Postgres/SQLite (optional), and supporting services.
- `README.md`: This file.

---

## 🗄 Database Schema
Example:  

```sql
CREATE TABLE player (
    player_id INTEGER NOT NULL,
    gsis_id VARCHAR,
    first_name VARCHAR NOT NULL,
    last_name VARCHAR NOT NULL,
    position VARCHAR NOT NULL,
    last_changed_date DATE NOT NULL,
    PRIMARY KEY (player_id)
);

CREATE TABLE performance (
    performance_id INTEGER NOT NULL,
    week_number VARCHAR NOT NULL,
    fantasy_points FLOAT NOT NULL,
    player_id INTEGER NOT NULL,
    last_changed_date DATE NOT NULL,
    PRIMARY KEY (performance_id),
    FOREIGN KEY(player_id) REFERENCES player (player_id)
);

-- Additional tables: league, team, week, team_player, team_week
⚙️ Setup Instructions
1. Clone the Repository
bash
Copy code
git clone https://github.com/michaelpapi/swc-airflow-pipeline.git
cd swc-airflow-pipeline
2. Create Local Database
Use the schema file to build your SQLite database:

bash
Copy code
sqlite3 analytics.db < schema.sql
3. Start Airflow with Docker
Ensure Docker and Docker Compose are installed. Then:

bash
Copy code
docker compose up -d
This launches:

Airflow Webserver → http://localhost:8080

Airflow Scheduler

Airflow Worker

Supporting services (Redis, Postgres if configured)

4. Configure Airflow Connections
Inside the Airflow UI (Admin > Connections):

API Connection

Conn Id: sportsworldcentral_url

Conn Type: HTTP

Host: http://127.0.0.1:8000 (or your API base URL)

Database Connection

Conn Id: analytics_database

Conn Type: SQLite

Schema: absolute path to your local db file, e.g. /opt/airflow/analytics.db

5. Trigger DAGs
Go to Airflow UI → http://localhost:8080

Enable the DAGs (e.g., recurring_player_api_insert_update_dag)

Trigger manually or wait for schedule (e.g., every 12 hours)

🔄 How the Pipeline Works
Health Check: First task calls the API health endpoint to verify service is online.

Fetch Data: DAG calls the API endpoint for the relevant resource (/players, /leagues, /teams, etc.).

Upsert Data: Results are inserted or updated into SQLite using shared_functions.py.

Example from the Player DAG:

python
Copy code
INSERT INTO player (
    player_id, gsis_id, first_name, last_name, position, last_changed_date
) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(player_id) DO UPDATE SET
    gsis_id=excluded.gsis_id,
    first_name=excluded.first_name,
    last_name=excluded.last_name,
    position=excluded.position,
    last_changed_date=excluded.last_changed_date;
🕒 Scheduling
Default schedule: every 12 hours (0 */12 * * *).

Can be adjusted in each DAG:

python
Copy code
@dag(schedule_interval="0 */24 * * *")   # once every 24 hours
📊 Monitoring
Check task logs inside Airflow UI.

Logs stored under /opt/airflow/logs/.

Each task will report success/failure and API response details.

🛠 Customization
Add new tables → define schema in schema.sql, write upsert_* function, and create new DAG.

Switch to PostgreSQL → update Airflow DB connection to Postgres instead of SQLite.

Extend transformations → process or clean API JSON inside shared_functions.py before insertion.

📌 Example DAGs
recurring_player_api_insert_update_dag.py → players data

recurring_league_api_insert_update_dag.py → leagues data

recurring_performance_api_insert_update_dag.py → weekly performances

(repeat for teams, weeks, etc.)

🧑‍💻 Skills Demonstrated
Data Engineering: ETL pipeline design with Airflow

Database Management: SQLite schema + upsert strategies

API Integration: Automated data pulls from REST API

Workflow Orchestration: Task scheduling and monitoring in Airflow

Production Practices: Modular code, error handling, extensibility

👤 Author
Developed by Uko Favour Chijioke
A Python & Django Developer exploring Data Engineering and Machine Learning pipelines with Apache Airflow.

📜 License
MIT License. Free to use and modify.