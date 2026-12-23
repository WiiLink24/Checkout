import config
from utils.utils import _build_serial_filter, _run_query
from datetime import datetime


def format_ans_cnt(ans_cnt):
    """Format ans_cnt into a 4-element array of digit counts."""
    ans_cnt_str = str(ans_cnt) if ans_cnt else "0"

    if len(ans_cnt_str) > 4:
        ans_cnt_str = ans_cnt_str[:4]

    uint_array = [0, 0, 0, 0]

    for i, digit in enumerate(ans_cnt_str):
        uint_array[4 - len(ans_cnt_str) + i] = int(digit)

    return uint_array


# Count functions for pagination


def count_user_polls(wii_numbers, db_url=None, use_cache=True):
    """Count total polls for given Wii numbers."""
    if db_url is None:
        db_url = getattr(config, "evc_db_url", None)
    if not db_url or not wii_numbers:
        return 0

    placeholders = ",".join(["%s"] * len(wii_numbers))
    query = f"""
        SELECT COUNT(DISTINCT question_id) AS count
        FROM votes
        WHERE wii_no IN ({placeholders}) AND type_cd = 0
    """
    result = _run_query(query, wii_numbers, db_url, use_cache=use_cache)
    return result[0].get("count", 0) if result else 0


def count_user_polls_per_wii(wii_numbers, db_url=None, use_cache=True):
    """Per-Wii poll vote counts: {wii_no: count}."""
    if db_url is None:
        db_url = getattr(config, "evc_db_url", None)
    if not db_url or not wii_numbers:
        return {}

    if isinstance(wii_numbers, str):
        wii_numbers = [wii_numbers]

    placeholders = ",".join(["%s"] * len(wii_numbers))
    query = f"""
        SELECT wii_no, COUNT(DISTINCT question_id) AS count
        FROM votes
        WHERE wii_no IN ({placeholders}) AND type_cd = 0
        GROUP BY wii_no
    """
    rows = _run_query(query, wii_numbers, db_url, use_cache=use_cache)
    return {row["wii_no"]: row["count"] for row in rows}


def count_user_suggestions(wii_numbers, db_url=None):
    """Count total suggestions for given Wii numbers."""
    if db_url is None:
        db_url = getattr(config, "evc_db_url", None)
    if not db_url or not wii_numbers:
        return 0

    placeholders = ",".join(["%s"] * len(wii_numbers))
    query = f"""
        SELECT COUNT(*) AS count
        FROM suggestions
        WHERE wii_no IN ({placeholders})
    """
    result = _run_query(query, wii_numbers, db_url)
    return result[0].get("count", 0) if result else 0


def fetch_user_polls(wii_numbers, limit=30, offset=0, db_url=None):
    """Fetch user's poll votes with question details from evc database."""
    if db_url is None:
        db_url = getattr(config, "evc_db_url", None)
    if not db_url:
        return []

    if not wii_numbers:
        return []

    # Build WHERE clause for Wii numbers
    placeholders = ",".join(["%s"] * len(wii_numbers))
    where_clause = f"v.wii_no IN ({placeholders}) AND v.type_cd = 0"

    query = f"""
        SELECT
            v.id, v.wii_no, v.question_id, v.type_cd, v.ans_cnt,
            q.question_id, q.content_english, q.choice1_english, q.choice2_english,
            q.type, q.category, q.date
        FROM votes v
        LEFT JOIN questions q ON v.question_id = q.question_id
        WHERE {where_clause}
        ORDER BY q.date DESC
        LIMIT {limit} OFFSET {offset}
    """
    polls = _run_query(query, wii_numbers, db_url)

    # Join votes and predictions for each question_id so we don't make multiple queries
    question_ids = []
    for poll in polls:
        question_id = poll.get("question_id")
        if question_id and question_id not in question_ids:
            question_ids.append(question_id)

    votes_map = {}
    predictions_map = {}
    if question_ids:
        question_placeholders = ",".join(["%s"] * len(question_ids))
        rows = _run_query(
            f"""
                SELECT question_id, type_cd, ans_cnt
                FROM votes
                WHERE question_id IN ({question_placeholders})
                  AND type_cd IN (0, 1)
                  AND wii_no IN ({placeholders})
            """,
            question_ids + wii_numbers,
            db_url,
        )
        for row in rows:
            target = votes_map if row.get("type_cd") == 0 else predictions_map
            target.setdefault(row.get("question_id"), []).append(
                format_ans_cnt(row.get("ans_cnt", "0"))
            )

    # Enrich polls with computed fields
    for poll in polls:
        question_id = poll.get("question_id")
        if question_id:
            poll["votes"] = votes_map.get(question_id, [])
            poll["predictions"] = predictions_map.get(question_id, [])

            formatted_votes = []
            for vote_array in poll["votes"]:
                for _ in range(vote_array[0]):
                    formatted_votes.append({"gender": "male", "choice": 1})
                for _ in range(vote_array[1]):
                    formatted_votes.append({"gender": "female", "choice": 1})
                for _ in range(vote_array[2]):
                    formatted_votes.append({"gender": "male", "choice": 2})
                for _ in range(vote_array[3]):
                    formatted_votes.append({"gender": "female", "choice": 2})
            poll["votes"] = formatted_votes

            formatted_predictions = []
            for prediction_array in poll["predictions"]:
                for _ in range(prediction_array[0]):
                    formatted_predictions.append({"gender": "male", "choice": 1})
                for _ in range(prediction_array[1]):
                    formatted_predictions.append({"gender": "female", "choice": 1})
                for _ in range(prediction_array[2]):
                    formatted_predictions.append({"gender": "male", "choice": 2})
                for _ in range(prediction_array[3]):
                    formatted_predictions.append({"gender": "female", "choice": 2})
            poll["predictions"] = formatted_predictions
    return polls


def fetch_user_suggestions(wii_numbers, limit=30, offset=0, db_url=None):
    """Fetch user's suggestions from evc database."""
    if db_url is None:
        db_url = getattr(config, "evc_db_url", None)
    if not db_url:
        return []

    if not wii_numbers:
        return []

    # Build WHERE clause for Wii numbers
    placeholders = ",".join(["%s"] * len(wii_numbers))
    where_clause = f"wii_no IN ({placeholders})"

    query = f"""
        SELECT * 
        FROM suggestions
        WHERE {where_clause}
        ORDER BY id DESC
        LIMIT {limit} OFFSET {offset}
    """
    suggestions = _run_query(query, wii_numbers, db_url)
    return suggestions
