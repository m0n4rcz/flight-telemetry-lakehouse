"""Streamlit 3-Tab Showcase Dashboard reading exclusively from Trino Lakehouse."""

from __future__ import annotations

import os

import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st
from trino.dbapi import connect

st.set_page_config(
    page_title="Flight Tracking Lakehouse",
    page_icon="✈️",
    layout="wide",
)

TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
TRINO_USER = os.getenv("TRINO_USER", "admin")
TRINO_CATALOG = os.getenv("TRINO_CATALOG", "iceberg")


def query_trino(sql: str) -> tuple[pd.DataFrame, str | None]:
    """Execute read-only SQL against Trino and return (DataFrame, error_message)."""
    try:
        conn = connect(
            host=TRINO_HOST,
            port=TRINO_PORT,
            user=TRINO_USER,
            catalog=TRINO_CATALOG,
            schema="silver",
        )
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description] if cur.description else []
        conn.close()
        return pd.DataFrame(rows, columns=cols), None
    except Exception as exc:
        return pd.DataFrame(), str(exc)


st.title("Flight Tracking System — Real-Time & Batch Lakehouse")
st.caption(
    "Medallion Architecture (Apache Iceberg on MinIO) • Redpanda + Spark Structured Streaming "
    "• Trino + dbt-trino + Airflow"
)

tab_radar, tab_analytics, tab_health = st.tabs(
    [
        "1. Live Radar & Real-Time Alerts",
        "2. Aviation Analytics (Gold Marts)",
        "3. Data Platform Health & Time Travel",
    ]
)


@st.fragment(run_every=5)
def render_live_radar() -> None:
    st.subheader("Live Aircraft Positions & Real-Time Anomaly Alerts (Auto-refresh 5s)")

    alerts_df, alerts_err = query_trino(
        """
        SELECT alert_id, icao24, callsign, alert_type, severity, description,
               latitude, longitude, round(altitude_ft, 0) AS altitude_ft,
               squawk, event_time, alert_ts
        FROM iceberg.silver.flight_alerts
        ORDER BY alert_ts DESC
        LIMIT 25
        """
    )

    if alerts_err:
        st.info(f"Waiting for `iceberg.silver.flight_alerts`: {alerts_err}")
    elif not alerts_df.empty:
        critical = alerts_df[alerts_df["severity"] == "CRITICAL"]
        if not critical.empty:
            top = critical.iloc[0]
            st.error(
                f"CRITICAL ALERT: {top['alert_type']} | "
                f"{top['callsign'] or top['icao24']} ({top['icao24']}) — {top['description']}"
            )
        else:
            top = alerts_df.iloc[0]
            st.warning(
                f"ACTIVE ALERT: {top['alert_type']} | "
                f"{top['callsign'] or top['icao24']} ({top['icao24']}) — {top['description']}"
            )

    positions_df, pos_err = query_trino(
        """
        WITH latest AS (
            SELECT *,
                   row_number() OVER (PARTITION BY icao24 ORDER BY event_time DESC) AS rn
            FROM iceberg.silver.flight_states_clean
            WHERE latitude IS NOT NULL AND longitude IS NOT NULL
        )
        SELECT icao24,
               coalesce(callsign, 'UNKNOWN') AS callsign,
               origin_country,
               latitude,
               longitude,
               round(coalesce(altitude_ft, 0), 0) AS altitude_ft,
               round(coalesce(speed_knots, 0), 0) AS speed_knots,
               coalesce(squawk, '----') AS squawk,
               cast(event_time AS varchar) AS event_time
        FROM latest
        WHERE rn = 1
        ORDER BY event_time DESC
        LIMIT 200
        """
    )

    if pos_err:
        st.info(f"Waiting for `iceberg.silver.flight_states_clean`: {pos_err}")
        return

    if positions_df.empty:
        st.info(
            "No flight telemetry in Silver yet. Run `make produce-chaos` and `make stream-start`."
        )
        return

    alert_icaos = set(alerts_df["icao24"].tolist()) if not alerts_df.empty else set()
    positions_df["has_alert"] = positions_df["icao24"].isin(alert_icaos)
    positions_df["color"] = positions_df.apply(
        lambda r: [239, 68, 68, 230]
        if r["has_alert"]
        else [34, 211, 238, 200]
        if r["altitude_ft"] > 20000
        else [59, 130, 246, 200],
        axis=1,
    )

    c1, c2, c3 = st.columns(3)
    c1.metric("Tracked Aircraft (Latest)", len(positions_df))
    c2.metric("Active Alerts (Recent)", len(alerts_df))
    c3.metric(
        "Avg Cruise Altitude (ft)",
        f"{int(positions_df['altitude_ft'].mean()):,}",
    )

    layer = pdk.Layer(
        "ScatterplotLayer",
        data=positions_df,
        get_position="[longitude, latitude]",
        get_fill_color="color",
        get_radius=18000,
        pickable=True,
    )
    view_state = pdk.ViewState(
        latitude=float(positions_df["latitude"].mean()),
        longitude=float(positions_df["longitude"].mean()),
        zoom=4.2,
        pitch=15,
    )
    st.pydeck_chart(
        pdk.Deck(
            layers=[layer],
            initial_view_state=view_state,
            tooltip={
                "text": (
                    "{callsign} ({icao24})\n"
                    "Alt: {altitude_ft} ft | Speed: {speed_knots} kts\n"
                    "Squawk: {squawk}\n"
                    "Time: {event_time}"
                )
            },
        )
    )

    if not alerts_df.empty:
        st.markdown("#### Recent Anomaly Alerts")
        st.dataframe(alerts_df, use_container_width=True, hide_index=True)


with tab_radar:
    render_live_radar()


with tab_analytics:
    st.subheader("Aviation Analytics — Gold Star Schema Marts")
    if st.button("Refresh Analytics", key="refresh_gold"):
        st.rerun()

    ops_df, ops_err = query_trino(
        """
        SELECT flight_date, operator, operator_icao, active_aircraft_count,
               total_segments, total_distance_km, avg_max_altitude_ft,
               alert_count, alerts_per_100_segments
        FROM iceberg.gold.mart_airline_operations_daily
        ORDER BY flight_date DESC, total_segments DESC
        """
    )
    seg_df, seg_err = query_trino(
        """
        SELECT segment_id, icao24, callsign, origin_country, segment_start_ts,
               segment_end_ts, duration_minutes, telemetry_points,
               total_distance_km, max_altitude_ft, avg_speed_knots
        FROM iceberg.gold.fct_flight_segments
        ORDER BY segment_end_ts DESC
        LIMIT 100
        """
    )

    if ops_err or seg_err:
        st.info(
            "Gold Marts chưa sẵn sàng — hãy chạy `make dbt-snapshot && make dbt-run` "
            "hoặc trigger `dag_lakehouse_dbt_pipeline` trong Airflow."
        )
        if ops_err:
            st.caption(f"Details: {ops_err}")
    elif not ops_df.empty:
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Total Flight Segments", f"{int(ops_df['total_segments'].sum()):,}")
        k2.metric("Total Distance (km)", f"{ops_df['total_distance_km'].sum():,.1f}")
        k3.metric("Operators Tracked", ops_df["operator"].nunique())
        k4.metric("Total Alerts in Mart", int(ops_df["alert_count"].sum()))

        col_l, col_r = st.columns(2)
        with col_l:
            fig_ops = px.bar(
                ops_df.groupby("operator", as_index=False)["total_distance_km"].sum(),
                x="operator",
                y="total_distance_km",
                title="Total Distance Flown by Operator (km)",
                color="operator",
            )
            st.plotly_chart(fig_ops, use_container_width=True)

        with col_r:
            cong_df, cong_err = query_trino(
                """
                SELECT date_hour_key, lat_grid, lon_grid,
                       active_aircraft_count, telemetry_events, total_alerts
                FROM iceberg.gold.mart_airspace_congestion_hourly
                ORDER BY date_hour_key DESC, telemetry_events DESC
                LIMIT 50
                """
            )
            if not cong_err and not cong_df.empty:
                cong_df["grid_cell"] = (
                    cong_df["lat_grid"].astype(str) + "°, " + cong_df["lon_grid"].astype(str) + "°"
                )
                fig_cong = px.bar(
                    cong_df.head(12),
                    x="grid_cell",
                    y="telemetry_events",
                    color="total_alerts",
                    title="Top Airspace Grid Cells (2° x 2°) by Density",
                )
                st.plotly_chart(fig_cong, use_container_width=True)

        st.markdown("#### Recent Sessionized Flight Segments (`fct_flight_segments`)")
        st.dataframe(seg_df, use_container_width=True, hide_index=True)

    st.markdown("#### SCD Type 2 Aircraft Dimension History (`dim_aircraft`)")
    dim_ac_df, dim_err = query_trino(
        """
        SELECT icao24, registration, model, operator, operator_icao, owner,
               valid_from, valid_to, is_current
        FROM iceberg.gold.dim_aircraft
        ORDER BY icao24, valid_from DESC
        """
    )
    if not dim_err and not dim_ac_df.empty:
        st.dataframe(dim_ac_df, use_container_width=True, hide_index=True)


with tab_health:
    st.subheader("Data Platform Health, Defense-in-Depth DLQ & Iceberg Time Travel")
    if st.button("Refresh Health", key="refresh_health"):
        st.rerun()

    dlq_summary, dlq_err = query_trino(
        """
        SELECT failed_stage, count(*) AS rejected_count
        FROM iceberg.bronze.flight_states_dlq
        GROUP BY failed_stage
        """
    )
    dlq_samples, _ = query_trino(
        """
        SELECT failed_at, failed_stage, error_reason, raw_payload, source_mode
        FROM iceberg.bronze.flight_states_dlq
        ORDER BY failed_at DESC
        LIMIT 20
        """
    )

    col_dlq, col_dq = st.columns(2)
    with col_dlq:
        st.markdown("#### Dead Letter Queue (`bronze.flight_states_dlq`)")
        if dlq_err:
            st.info(f"Waiting for DLQ table: {dlq_err}")
        elif dlq_summary.empty:
            st.success("0 DLQ records.")
        else:
            st.dataframe(dlq_summary, use_container_width=True, hide_index=True)
            st.dataframe(dlq_samples, use_container_width=True, hide_index=True)

    with col_dq:
        st.markdown("#### Data Quality Audit Log (`gold.dq_audit_log`)")
        dq_df, dq_err = query_trino(
            """
            SELECT checked_at, run_id, test_unique_id, status, failures, execution_time_sec
            FROM iceberg.gold.dq_audit_log
            ORDER BY checked_at DESC
            LIMIT 30
            """
        )
        if dq_err:
            st.info(
                "Chưa có `gold.dq_audit_log` — sẽ được tạo tự động khi chạy Airflow DAG "
                "`dag_lakehouse_dbt_pipeline`."
            )
        elif not dq_df.empty:
            st.dataframe(dq_df, use_container_width=True, hide_index=True)

    st.divider()
    st.markdown("#### Iceberg Snapshot & Time Travel Explorer (`silver.flight_states_clean`)")
    snaps_df, snap_err = query_trino(
        """
        SELECT cast(snapshot_id AS varchar) AS snapshot_id,
               cast(committed_at AS varchar) AS committed_at,
               operation
        FROM iceberg.silver."flight_states_clean$snapshots"
        ORDER BY committed_at DESC
        LIMIT 20
        """
    )
    if snap_err:
        st.info(f"Snapshots unavailable: {snap_err}")
    elif not snaps_df.empty:
        st.dataframe(snaps_df, use_container_width=True, hide_index=True)
        if len(snaps_df) >= 2:
            snap_ids = snaps_df["snapshot_id"].tolist()
            s_col1, s_col2 = st.columns(2)
            snap_new = s_col1.selectbox("Snapshot B (Newer)", snap_ids, index=0)
            snap_old = s_col2.selectbox(
                "Snapshot A (Older)", snap_ids, index=min(1, len(snap_ids) - 1)
            )

            cnt_new_df, _ = query_trino(
                "SELECT count(*) AS cnt FROM iceberg.silver.flight_states_clean "
                f"FOR VERSION AS OF {snap_new}"
            )
            cnt_old_df, _ = query_trino(
                "SELECT count(*) AS cnt FROM iceberg.silver.flight_states_clean "
                f"FOR VERSION AS OF {snap_old}"
            )
            if not cnt_new_df.empty and not cnt_old_df.empty:
                c_new = int(cnt_new_df.iloc[0]["cnt"])
                c_old = int(cnt_old_df.iloc[0]["cnt"])
                m1, m2, m3 = st.columns(3)
                m1.metric(f"Rows @ Snapshot {snap_old}", f"{c_old:,}")
                m2.metric(f"Rows @ Snapshot {snap_new}", f"{c_new:,}")
                m3.metric("Delta", f"{c_new - c_old:+,}")
