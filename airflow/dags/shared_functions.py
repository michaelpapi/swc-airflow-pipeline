import logging
import json
from airflow.hooks.base import BaseHook

def upsert_player_data(player_json):
    import sqlite3
    import pandas as pd

    # fetch the connection object
    database_conn_id = 'analytics_database'

    # uses Airflow hook to retrieve the connection defined in the Airflow user interface
    connection = BaseHook.get_connection(database_conn_id)

    sqlite_db_path = connection.schema

    if player_json:

        player_data = json.loads(player_json)

        # Use a context manager for the SQLite connection
        with sqlite3.connect(sqlite_db_path) as conn:
            cursor = conn.cursor()

            # insert each player record into the 'player' table
            for player in player_data:
                try:
                    cursor.execute(
                        """
                        INSERT INTO player (
                        player_id, gsis_id, first_name, last_name,
                        position, last_changed_date)

                        VALUES( ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(player_id) DO UPDATE
                        SET
                            gsis_id = excluded.gsis_id,
                            first_name = excluded.first_name,
                            last_name = excluded.last_name,
                            position = excluded.position,
                            last_changed_date = excluded.last_changed_date
                        """, (
                            player['player_id'], player['gsis_id'],
                            player['first_name'],
                            player['last_name'],
                            player['position'],
                            player['last_changed_date']
                    )
                    )
                except Exception as e:
                    logging.error(
                        f"Failed to insert player {player['player_id']}: {e}"
                    )
                    raise

    else:
        logging.warning("No player data found.")
        raise ValueError(
            "No player data found. Task failed due to missing data."
        )


def upsert_league_data(league_json):
    import sqlite3
    connection = BaseHook.get_connection("analytics_database")
    sqlite_db_path = connection.schema
    league_data = json.loads(league_json)

    with sqlite3.connect(sqlite_db_path) as conn:
        cursor = conn.cursor()
        for league in league_data:
            try:
                cursor.execute(
                    """
                    INSERT INTO league(
                    league_id, league_name, scoring_type, last_changed_date
                    ) VALUES (?, ?, ?, ?)
                    ON CONFLICT(league_id) DO UPDATE SET
                        league_name=excluded.league_name,
                        scoring_type=excluded.scoring_type,
                        last_changed_date=excluded.last_changed_date
                    """, (
                        league['league_id'], league["league_name"], league["scoring_type"],
                        league["last_changed_date"]
                )
            )
            except Exception as e:
                logging.error(f"Failed to insert league {league['league_id']}: {e}")
                raise

def upsert_team_data(team_json):
    import sqlite3
    connection = BaseHook.get_connection("analytics_database")
    sqlite_db_path = connection.schema
    team_data = json.loads(team_json)

    with sqlite3.connect(sqlite_db_path) as conn:
        cursor = conn.cursor()
        for team in team_data:
            try:
                cursor.execute(
                    """
                    INSERT INTO team (
                    team_id, team_name, league_id, last_changed_date
                    ) VALUES (?, ?, ?, ?)
                    ON CONFLICT(team_id) DO UPDATE SET
                        team_name=excluded.team_name,
                        league_id=excluded.league_id,
                        last_changed_date=excluded.last_changed_date
                    """, (
                        team["team_id"],  team["team_name"],
                        team["league_id"], team["last_changed_date"]
                    )
                )

            except Exception as e:
                logging.error(f"Failed to insert team {team['team_id']}: {e}")
                raise


def upsert_week_data(week_json):
    import sqlite3
    connection = BaseHook.get_connection("analytics_database")
    sqlite_db_path = connection.schema
    week_data = json.loads(week_json)

    with sqlite3.connect(sqlite_db_path) as conn:
        cursor = conn.cursor()
        for week in week_data:
            try:
                cursor.execute( """
                    INSERT INTO week (
                    week_number, ppr_8_max_points, ppr_10_max_points,
                    ppr_12_max_points, ppr_14_max_points,
                    half_ppr_8_max_points, half_ppr_10_max_points,
                    half_ppr_12_max_points, half_ppr_14_max_points,
                    std_8_max_points, std_10_max_points,
                    std_12_max_points, std_14_max_points,
                    last_changed_date
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(week_number) DO UPDATE SET
                    ppr_8_max_points=excluded.ppr_8_max_points,
                    ppr_10_max_points=excluded.ppr_10_max_points,
                    ppr_12_max_points=excluded.ppr_12_max_points,
                    ppr_14_max_points=excluded.ppr_14_max_points,
                    half_ppr_8_max_points=excluded.half_ppr_8_max_points,
                    half_ppr_10_max_points=excluded.half_ppr_10_max_points,
                    half_ppr_12_max_points=excluded.half_ppr_12_max_points,
                    half_ppr_14_max_points=excluded.half_ppr_14_max_points,
                    std_8_max_points=excluded.std_8_max_points,
                    std_10_max_points=excluded.std_10_max_points,
                    std_12_max_points=excluded.std_12_max_points,
                    std_14_max_points=excluded.std_14_max_points,
                    last_changed_date=excluded.last_changed_date
            """, (
                week["week_number"], week["ppr_8_max_points"], week["ppr_10_max_points"],
                week["ppr_12_max_points"], week["ppr_14_max_points"],
                week["half_ppr_8_max_points"], week["half_ppr_10_max_points"],
                week["half_ppr_12_max_points"], week["half_ppr_14_max_points"],
                week["std_8_max_points"], week["std_10_max_points"],
                week["std_12_max_points"], week["std_14_max_points"],
                week["last_changed_date"]
            ))

            except Exception as e:
                logging.error(f"Failed to insert team {week['week_id']}: {e}")
                raise


def upsert_performance_data(performance_json):
    import sqlite3
    connection = BaseHook.get_connection("analytics_database")
    sqlite_db_path = connection.schema
    performance_data = json.loads(performance_json)

    with sqlite3.connect(sqlite_db_path) as conn:
        cursor = conn.cursor()
        for perf in performance_data:
            try:
                cursor.execute("""
                INSERT INTO performance (
                    performance_id, week_number, fantasy_points,
                    player_id, last_changed_date
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(performance_id) DO UPDATE SET
                    week_number=excluded.week_number,
                    fantasy_points=excluded.fantasy_points,
                    player_id=excluded.player_id,
                    last_changed_date=excluded.last_changed_date
            """, (
                perf["performance_id"], perf["week_number"],
                perf["fantasy_points"], perf["player_id"],
                perf["last_changed_date"]
            ))

            except Exception as e:
                logging.error(f"Failed to insert performance {perf['performance_id']}: {e}")
                raise


def upsert_team_player_data(team_player_json):
    import sqlite3
    connection = BaseHook.get_connection("analytics_database")
    sqlite_db_path = connection.schema
    tp_data = json.loads(team_player_json)

    with sqlite3.connect(sqlite_db_path) as conn:
        cursor = conn.cursor()
        for tp in tp_data:
            try:
                cursor.execute("""
                INSERT INTO team_player (
                    team_id, player_id, last_changed_date
                ) VALUES (?, ?, ?)
                ON CONFLICT(team_id, player_id) DO UPDATE SET
                    last_changed_date=excluded.last_changed_date
            """, (
                tp["team_id"], tp["player_id"], tp["last_changed_date"]
            ))

            except Exception as e:
                logging.error(f"Failed to insert team_player for player {tp['player_id']}: {e}")
                raise


def upsert_team_week_data(team_week_json):
    import sqlite3
    connection = BaseHook.get_connection("analytics_database")
    sqlite_db_path = connection.schema
    tw_data = json.loads(team_week_json)

    with sqlite3.connect(sqlite_db_path) as conn:
        cursor = conn.cursor()
        for tw in tw_data:
            try:
                cursor.execute("""
                INSERT INTO team_week (
                    team_id, week_number, fantasy_points, last_changed_date
                ) VALUES (?, ?, ?, ?)
                ON CONFLICT(team_id, week_number) DO UPDATE SET
                    fantasy_points=excluded.fantasy_points,
                    last_changed_date=excluded.last_changed_date
            """, (
                tw["team_id"], tw["week_number"],
                tw["fantasy_points"], tw["last_changed_date"]
            ))

            except Exception as e:
                logging.error(f"Failed to insert team_week for team {tw['team_id']}: {e}")
                raise

