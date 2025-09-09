# 🍔 Food Delivery Operations Intelligence Agent with LangGraph and Snowflake

An **agentic analytics workflow** for a food-delivery domain that answers questions, computes KPIs, and runs a simple **late-delivery root-cause analysis (RCA)** over data stored in **Snowflake**.  
Built with **LangGraph** (orchestration), **OpenAI** (NL→SQL & narratives), and strict **guardrails** for read-only access.

---

## 1. Features
- **Natural Language → SQL** for ad‑hoc analytics (read‑only, table‑whitelisted)
- **KPI Pack** tool: on‑time rate, AOV, p50 delivery time by zone
- **Late-Delivery RCA** tool: breakdown by zone, restaurant×vehicle + narrative summary
- **Auto-Repair** retry when SQL errors occur (schema + error‑aware)
- **Composable workflow** via LangGraph nodes (intent→path routing)

---

## 2. Architecture

```mermaid
flowchart TD
    A[User Query] --> B[Intent Router]
    B -->|SQL_QA| C[Schema Node]
    C --> D[NL→SQL Node]
    D --> E[Validate: Guardrails]
    E -->|Safe| F[Execute on Snowflake]
    E -->|Unsafe| G[Return Error]
    F --> H[Optional Fix Node] --> D
    F --> I[Results Returned]

    B -->|KPI_PACK| J[KPI Pack (Fixed SQL)]
    J --> I

    B -->|LATE_RCA| K[RCA Queries (Fixed SQL)]
    K --> L[Narrative (LLM)]
    L --> I
```

---

## 3. Project Structure
```
food_delivery_agent/
│
├── delivery_agent.py     # Main agent (LangGraph pipeline with 3 intents)
├── requirements.txt      # Python dependencies
├── .env                  # Env vars (Snowflake + OpenAI)
└── README.md             # This file
```

---

## 4. Prerequisites
- Python 3.10+
- Snowflake account (warehouse, database, schema)
- OpenAI API key

---

## 5. Setup

### 5.1 Create and activate a virtual environment
```bash
python -m venv venv
# Windows
venv\Scripts\activate
# macOS/Linux
source venv/bin/activate
```

### 5.2 Install dependencies
```bash
pip install -r requirements.txt
```

**requirements.txt**
```txt
python-dotenv
snowflake-connector-python
pandas
langgraph
openai
```

### 5.3 Configure environment variables
Create a `.env` file in the project root:
```ini
OPENAI_API_KEY=sk-...
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=youraccount.region.cloud
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=DELIVERY_DB
SNOWFLAKE_SCHEMA=OPS
```

### 5.4 Seed sample data (Snowflake)
Create the **DELIVERY_DB.OPS** schema and tables and insert sample rows (Zones, Restaurants, Couriers, Orders, Order_Items, Ratings, Delivery_Events).  
Use your seed SQL or ask for the snippet again if needed.

---

## 6. Usage

Run the agent with a sample question (change the prompt as you like):
```bash
python delivery_agent.py
```

Inside `delivery_agent.py`:
```python
if __name__ == "__main__":
    q = "Why are deliveries late? Break down the drivers."
    state = AgentState(user_query=q)
    out = app.invoke(state, config={"configurable": {"thread_id":"delivery-demo-1"}})

    if out.intent == "SQL_QA":
        print("\n[INTENT] SQL_QA")
        print("\nSQL:\n", out.sql)
        print("\nRESULT (first 5):\n", out.result[:5] if out.result else out.error)
    elif out.intent == "KPI_PACK":
        print("\n[INTENT] KPI_PACK")
        import json; print(json.dumps(out.kpis, indent=2))
    else:
        print("\n[INTENT] LATE_RCA")
        import json; print(json.dumps(out.rca, indent=2))
        print("\nNarrative:\n", out.narrative)
```

---

## 7. Example Prompts
- **SQL_QA:** “Median delivery time by zone”, “Which vehicle has highest average minutes?”  
- **KPI_PACK:** “give kpi pack”, “on‑time rate and p50 by zone”  
- **LATE_RCA:** “late deliveries root cause by zone and restaurant”

---

## 8. Guardrails
- Only **`SELECT`** queries are allowed for NL→SQL path.
- DDL/DML blocked: `CREATE`, `INSERT`, `UPDATE`, `DELETE`, `ALTER`, `DROP`, `MERGE`, etc.
- Table whitelist (edit in code as needed):
  - `OPS.ZONES`, `OPS.RESTAURANTS`, `OPS.COURIERS`
  - `OPS.ORDERS`, `OPS.ORDER_ITEMS`, `OPS.RATINGS`, `OPS.DELIVERY_EVENTS`

---

## 9. Notes & Next Steps
- Add a **Streamlit UI** for non‑technical users (search box, table view, quick charts).
- Extend intents (e.g., **cohort retention**, **courier performance**, **surge/peak windows**).
- Add **CSV export** and **query history**.
