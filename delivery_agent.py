# pip install python-dotenv snowflake-connector-python langgraph openai pandas
import os, re, json
import pandas as pd
import snowflake.connector
from dotenv import load_dotenv
from typing import Any, Dict, List
from pydantic import BaseModel
from langgraph.graph import StateGraph, END
from langgraph.checkpoint.memory import MemorySaver
from openai import OpenAI
from decimal import Decimal
from datetime import date, datetime
import pandas as pd


load_dotenv()
client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))

ALLOWED_TABLES = {
    "OPS.ZONES","OPS.RESTAURANTS","OPS.COURIERS",
    "OPS.ORDERS","OPS.ORDER_ITEMS","OPS.RATINGS","OPS.DELIVERY_EVENTS"
}
DDL_DML = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE|GRANT|REVOKE)\b", re.I)

def sf_conn():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE","COMPUTE_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE","DELIVERY_DB"),
        schema=os.getenv("SNOWFLAKE_SCHEMA","OPS"),
    )

def get_schema_summary() -> str:
    q = """
    SELECT TABLE_SCHEMA||'.'||TABLE_NAME AS T, COLUMN_NAME, DATA_TYPE
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA='OPS'
    ORDER BY T, ORDINAL_POSITION
    """
    with sf_conn() as c, c.cursor() as cur:
        cur.execute(q)
        rows = cur.fetchall()
    schema = {}
    for t, col, typ in rows:
        schema.setdefault(t, []).append(f"{col}:{typ}")
    return "\n".join(f"{t}({', '.join(cols)})" for t, cols in schema.items())

def is_safe_sql(sql: str) -> bool:
    if not sql.strip().upper().startswith("SELECT"): return False
    if DDL_DML.search(sql): return False
    # Forbid tables outside whitelist (FROM/JOIN)
    for token in re.findall(r"(?:FROM|JOIN)\s+([A-Z_][A-Z0-9_\.]*)", sql.upper()):
        base = token.replace('"','')
        if base not in {t.upper() for t in ALLOWED_TABLES}:
            return False
    return True

def run_sql_df(sql: str, limit:int=1000) -> pd.DataFrame:
    with sf_conn() as c, c.cursor(snowflake.connector.DictCursor) as cur:
        cur.execute(f"{sql} LIMIT {limit}")
        rows = cur.fetchall()
        return pd.DataFrame(rows)

def nl_to_sql(question: str, schema_summary: str) -> str:
    prompt = f"""
You are a Snowflake SQL expert. Generate a single SELECT query (no comments).
Use only these tables/columns:
{schema_summary}

User question: {question}
Return ONLY SQL, fully qualified with schema if needed (like OPS.ORDERS).
"""
    resp = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role":"user","content":prompt}],
        temperature=0
    )
    return resp.choices[0].message.content.strip().strip("`").rstrip(";")

def choose_intent(question: str) -> str:
    # Very lightweight router via LLM
    prompt = f"""
Classify the user's intent as one of: SQL_QA, KPI_PACK, LATE_RCA.
- SQL_QA: arbitrary analytic question
- KPI_PACK: wants service levels, aov, medians by zone
- LATE_RCA: reasons/drivers for late deliveries

Question: {question}
Return only one label.
"""
    r = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role":"user","content":prompt}],
        temperature=0
    )
    return r.choices[0].message.content.strip().upper()

# ------- KPI pack (fixed SQL templates) -------
def kpi_pack() -> Dict[str, Any]:
    kpis = {}
    kpis["on_time_rate"] = run_sql_df("""
        SELECT COUNT_IF(DATEDIFF('minute', ORDER_TS, DROPOFF_TS) <= 45)*1.0/NULLIF(COUNT(*),0) AS on_time_rate
        FROM OPS.ORDERS WHERE STATUS='COMPLETED'
    """)["ON_TIME_RATE"].iloc[0]
    kpis["aov"] = run_sql_df("""
        SELECT AVG(SUBTOTAL + DELIVERY_FEE - DISCOUNT) AS aov
        FROM OPS.ORDERS WHERE STATUS='COMPLETED'
    """)["AOV"].iloc[0]
    kpis["p50_by_zone"] = run_sql_df("""
        SELECT z.ZONE_NAME,
               MEDIAN(DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS)) AS P50_MIN
        FROM OPS.ORDERS o
        JOIN OPS.RESTAURANTS r USING (RESTAURANT_ID)
        JOIN OPS.ZONES z USING (ZONE_ID)
        WHERE o.STATUS='COMPLETED'
        GROUP BY z.ZONE_NAME
        ORDER BY P50_MIN
    """).to_dict(orient="records")
    return kpis

# ------- Late RCA (a few targeted slices) -------
def late_rca() -> Dict[str, Any]:
    out = {}
    out["by_zone"] = run_sql_df("""
        SELECT z.ZONE_NAME, COUNT(*) AS late_cnt,
               ROUND(AVG(DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS)),2) AS avg_mins
        FROM OPS.ORDERS o
        JOIN OPS.RESTAURANTS r USING (RESTAURANT_ID)
        JOIN OPS.ZONES z USING (ZONE_ID)
        WHERE o.STATUS='COMPLETED'
          AND DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS) > 45
        GROUP BY z.ZONE_NAME
        ORDER BY late_cnt DESC, avg_mins DESC
    """).to_dict(orient="records")

    out["by_restaurant_vehicle"] = run_sql_df("""
        SELECT r.NAME AS restaurant, c.VEHICLE,
               COUNT(*) AS late_cnt,
               ROUND(AVG(DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS)),2) AS avg_mins
        FROM OPS.ORDERS o
        JOIN OPS.RESTAURANTS r USING (RESTAURANT_ID)
        JOIN OPS.COURIERS c USING (COURIER_ID)
        WHERE o.STATUS='COMPLETED'
          AND DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS) > 45
        GROUP BY r.NAME, c.VEHICLE
        ORDER BY late_cnt DESC, avg_mins DESC
    """).to_dict(orient="records")

    out["rating_vs_time"] = run_sql_df("""
        SELECT 
          CASE WHEN DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS) <= 30 THEN '≤30'
               WHEN DATEDIFF('minute', o.ORDER_TS, o.DROPOFF_TS) <= 45 THEN '31-45'
               ELSE '45+' END AS bucket,
          ROUND(AVG(r.CUSTOMER_RATING),2) AS avg_rating,
          COUNT(*) AS n
        FROM OPS.ORDERS o
        LEFT JOIN OPS.RATINGS r USING (ORDER_ID)
        WHERE o.STATUS='COMPLETED'
        GROUP BY bucket
        ORDER BY CASE bucket WHEN '≤30' THEN 1 WHEN '31-45' THEN 2 ELSE 3 END
    """).to_dict(orient="records")
    return out

def _json_safe(o):
    if isinstance(o, Decimal):
        return float(o)
    if isinstance(o, (datetime, date, pd.Timestamp)):
        return o.isoformat()
    return str(o)  # fallback


def narrate_rca(rca: dict) -> str:
    payload = json.dumps(rca, indent=2, default=_json_safe)
    prompt = f"""
You are an ops analyst. Summarize late delivery drivers using these JSON slices:
{payload}

Write 4-6 short bullet points: biggest zone effects, worst restaurant/vehicle pairs, and whether long deliveries correlate with lower ratings.
"""
    r = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role":"user","content":prompt}],
        temperature=0.2
    )
    return r.choices[0].message.content.strip()

# --------- LangGraph state & nodes ----------
class AgentState(BaseModel):
    user_query: str
    schema_summary: str = ""
    intent: str = ""
    sql: str = ""
    result: Any = None
    error: str = ""
    kpis: Dict[str, Any] = {}
    rca: Dict[str, Any] = {}
    narrative: str = ""

def node_intent(state: AgentState):
    state.intent = choose_intent(state.user_query)
    return state

def node_schema(state: AgentState):
    state.schema_summary = get_schema_summary()
    return state

def node_nl2sql(state: AgentState):
    state.sql = nl_to_sql(state.user_query, state.schema_summary)
    return state

def node_validate(state: AgentState):
    if not is_safe_sql(state.sql):
        state.error = "Unsafe or invalid SQL (only SELECT on whitelisted tables allowed)."
    return state

def node_exec(state: AgentState):
    if state.error: return state
    try:
        df = run_sql_df(state.sql, limit=1000)
        state.result = df.to_dict(orient="records")
    except Exception as e:
        state.error = f"Execution error: {e}"
    return state

def node_fix(state: AgentState):
    if not state.error: return state
    # One-shot repair
    prompt = f"""
Your previous SQL failed with: {state.error}
Schema:
{state.schema_summary}
Question: {state.user_query}
Return a corrected SELECT-only SQL using only OPS.* tables. Return ONLY SQL.
"""
    r = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role":"user","content":prompt}],
        temperature=0
    )
    cand = r.choices[0].message.content.strip().strip("`").rstrip(";")
    if is_safe_sql(cand):
        state.sql = cand
        state.error = ""
        return node_exec(state)
    return state

def node_kpi(state: AgentState):
    state.kpis = kpi_pack()
    return state

def node_rca(state: AgentState):
    state.rca = late_rca()
    state.narrative = narrate_rca(state.rca)
    return state

# -------- Graph construction --------
graph = StateGraph(AgentState)

# Entry route
graph.add_node("intent", node_intent)

# SQL_QA branch
graph.add_node("schema", node_schema)
graph.add_node("nl2sql", node_nl2sql)
graph.add_node("validate", node_validate)
graph.add_node("exec", node_exec)
graph.add_node("fix", node_fix)

# KPI and RCA branches
graph.add_node("kpi", node_kpi)
graph.add_node("rca", node_rca)

graph.set_entry_point("intent")

# Routing edges
def to_sql_qa(state: AgentState) -> bool: return state.intent == "SQL_QA"
def to_kpi(state: AgentState) -> bool: return state.intent == "KPI_PACK"
def to_rca(state: AgentState) -> bool: return state.intent == "LATE_RCA"

graph.add_conditional_edges(
    "intent",
    lambda s: "SQL_QA" if to_sql_qa(s) else ("KPI_PACK" if to_kpi(s) else ("LATE_RCA" if to_rca(s) else "SQL_QA")),
    {
        "SQL_QA": "schema",
        "KPI_PACK": "kpi",
        "LATE_RCA": "rca"
    }
)

# SQL path edges
graph.add_edge("schema","nl2sql")
graph.add_edge("nl2sql","validate")
graph.add_edge("validate","exec")
graph.add_edge("exec","fix")
graph.add_edge("fix", END)

# KPI/RCA ends
graph.add_edge("kpi", END)
graph.add_edge("rca", END)

# Compile with memory (so pass a thread_id when invoking)
checkpointer = MemorySaver()
app = graph.compile(checkpointer=checkpointer)
config = {"configurable": {"thread_id": "fooddelivery-demo-1"}}

def to_jsonable(x):
    """Recursively convert Decimals/datetimes/etc. to JSON-serializable types."""
    if isinstance(x, Decimal):
        return float(x)
    if isinstance(x, (datetime, date, pd.Timestamp)):
        return x.isoformat()
    if isinstance(x, dict):
        return {k: to_jsonable(v) for k, v in x.items()}
    if isinstance(x, (list, tuple, set)):
        t = type(x)
        return t(to_jsonable(v) for v in x)
    return x

if __name__ == "__main__":
    # Try different questions by changing the prompt:
    q = "Why are deliveries late? Break down the drivers."  # try: "give kpi pack" or "top restaurants by AOV"
    state = AgentState(user_query=q)
    out = app.invoke(state, config=config) if config else app.invoke(state)

    print(out)
    
    if out["intent"] == "SQL_QA":
        print("\n[INTENT] SQL_QA")
        print("\nSQL:\n", out["sql"])
        print("\nRESULT (first 5):\n", out.result[:5] if out.result else out.error)
    elif out["intent"] == "KPI_PACK":
        print("\n[INTENT] KPI_PACK")
        print(json.dumps(to_jsonable(out["kpis"]), indent=2))
    else:
        print("\n[INTENT] LATE_RCA")
        print(json.dumps(to_jsonable(out["rca"]), indent=2))
        print("\nNarrative:\n", out["narrative"])