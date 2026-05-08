# RFEA Ranking Gold Athlete ID Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add canonical `athlete_id` to `gold.rfea_ranking` while preserving `NULL` for unmatched rows.

**Architecture:** Keep `silver.rfea_ranking` as the source of truth for canonical athlete resolution and extend the gold projection to include that column. Update the gold DDL to match the runtime schema and lock the change with a small query-level contract test plus a flow-level regression test.

**Tech Stack:** Python, PySpark, Delta Lake, pytest.

---

### Task 1: Lock The Gold Contract In Tests

**Files:**
- Modify: `tests/test_rfea_ranking_queries.py`
- Modify: `tests/test_rfea_ranking_flow.py`

- [ ] **Step 1: Write a failing query-level test for the gold select list**

```python
def test_gold_selects_canonical_athlete_id():
    gold = RFEA_RANKING_STEPS["rfea_ranking"]["gold"]
    select_step = next(step for step in gold if isinstance(step, SelectStep))

    assert "athlete_id" in select_step._columns
```

- [ ] **Step 2: Run the targeted query test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_queries.py -k gold_selects_canonical_athlete_id -q`
Expected: FAIL because the current gold select does not include `athlete_id`.

- [ ] **Step 3: Write a failing flow-level regression test for matched and unmatched rows**

```python
def test_gold_keeps_canonical_athlete_id_and_nulls(monkeypatch):
    spark = config.get_spark()
    silver_df = spark.createDataFrame(
        [
            {
                "athlete_id": 101,
                "athlete_name": "Runner One",
                "event_name": "60m",
                "performance_mark": "6.60",
                "reaction_time": None,
                "wind": None,
                "birth_date": None,
                "country": "ESP",
                "federation": "MAD",
                "club": "Club A",
                "championship": None,
                "position": 1,
                "city": "Madrid",
                "event_date": None,
            },
            {
                "athlete_id": None,
                "athlete_name": "Runner Two",
                "event_name": "200m",
                "performance_mark": "21.50",
                "reaction_time": None,
                "wind": None,
                "birth_date": None,
                "country": "ESP",
                "federation": "CAT",
                "club": "Club B",
                "championship": None,
                "position": 2,
                "city": "Barcelona",
                "event_date": None,
            },
        ]
    )

    captured = {}

    def fake_run(self, df, table, mode="error", **kwargs):
        captured["table"] = table
        captured["rows"] = [row.asDict() for row in df.collect()]
        return table

    monkeypatch.setattr(DeltaSink, "run", fake_run)

    flow = RfeaRankingFlow()
    flow._gold(silver_df)

    assert captured["table"] == "gold.rfea_ranking"
    assert captured["rows"][0]["athlete_id"] == 101
    assert captured["rows"][1]["athlete_id"] is None
```

- [ ] **Step 4: Run the targeted flow test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k gold_keeps_canonical_athlete_id_and_nulls -q`
Expected: FAIL because the current gold projection drops `athlete_id`.

### Task 2: Extend The Gold Projection And Schema

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/queries.py`
- Modify: `src/orchestration/ddl/tables.py`
- Test: `tests/test_rfea_ranking_queries.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] **Step 1: Add `athlete_id` to the gold select list**

```python
        "gold": [
            SelectStep(
                [
                    "athlete_id",
                    "athlete_name",
                    "event_name",
                    "performance_mark",
                    "reaction_time",
                    "wind",
                    "birth_date",
                    "country",
                    "federation",
                    "club",
                    "championship",
                    "position",
                    "city",
                    "event_date",
                ]
            )
        ],
```

- [ ] **Step 2: Add `athlete_id INT` to the gold DDL**

```python
    "gold.rfea_ranking": """
        athlete_id        INT,
        athlete_name      STRING,
        event_name        STRING,
        performance_mark  STRING,
        reaction_time     STRING,
        wind              STRING,
        birth_date        DATE,
        country           STRING,
        federation        STRING,
        club              STRING,
        championship      STRING,
        position          INT,
        city              STRING,
        event_date        DATE
    """,
```

- [ ] **Step 3: Run the targeted tests to verify they pass**

Run: `uv run pytest tests/test_rfea_ranking_queries.py -k gold_selects_canonical_athlete_id -q`
Expected: PASS

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k gold_keeps_canonical_athlete_id_and_nulls -q`
Expected: PASS

### Task 3: Verify End-To-End Gold Promotion

**Files:**
- Check: `src/orchestration/flows/rfea_ranking/etl.py`
- Check: local catalog table `gold.rfea_ranking`

- [ ] **Step 1: Run the focused RFEA ranking test set**

Run: `uv run pytest tests/test_rfea_ranking_queries.py tests/test_rfea_ranking_flow.py -q`
Expected: PASS

- [ ] **Step 2: Run the gold layer**

Run: `uv run python -m src.orchestration.flows rfea-ranking --layer gold`
Expected: command completes and writes `gold.rfea_ranking`

- [ ] **Step 3: Inspect the resulting table schema and a couple rows**

Run: `uv run python -c "from src.utils.config import config; spark=config.get_spark(); df=spark.table('gold.rfea_ranking'); print(df.schema.simpleString()); print(df.select('athlete_id', 'athlete_name', 'event_name').limit(3).toPandas().to_string(index=False))"`
Expected: schema includes `athlete_id:int` and unmatched rows remain `NULL`.
