"""
ReconcileIQ Phase 16 — Streamlit Operations Copilot.

Presentation layer only.

Dashboard reads use reconcileiq_streamlit:
    Gold reporting facts/dimensions
    curated DQ/reconciliation outputs
    immutable AI evidence

Copilot execution reuses the separate Phase 14 reconcileiq_copilot
security boundary.

No anomaly ground truth, Silver baseline, or working-feed access is
required by this application.
"""

import os

import altair as alt
import pandas as pd
import streamlit as st

from src.ai.copilot import (
    OpenAIResponsesProvider,
    run_copilot,
)
from src.ui import data_access


DB = os.getenv(
    "RECONCILEIQ_DB_DSN",
    data_access.DEFAULT_DB,
)

STREAMLIT_ROLE = "reconcileiq_streamlit"
COPILOT_ROLE = "reconcileiq_copilot"


st.set_page_config(
    page_title="ReconcileIQ",
    page_icon="🔎",
    layout="wide",
    initial_sidebar_state="expanded",
)


def fmt_int(value):
    if value is None or pd.isna(value):
        return "—"

    return f"{int(value):,}"


def fmt_money(value):
    if value is None or pd.isna(value):
        return "—"

    return f"${float(value):,.2f}"


def fmt_pct(value):
    if value is None or pd.isna(value):
        return "—"

    return f"{float(value) * 100:.2f}%"


@st.cache_data(ttl=30, show_spinner=False)
def cached_runs():
    return data_access.list_runs(
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_overview(run_id):
    return data_access.overview_metrics(
        run_id,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_statuses(run_id):
    return data_access.reconciliation_statuses(
        run_id,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_exceptions(run_id, limit):
    return data_access.reconciliation_exceptions(
        run_id,
        limit,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_case_detail(reconciliation_id):
    return data_access.reconciliation_case_detail(
        reconciliation_id,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_dq(run_id):
    return data_access.dq_results(
        run_id,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_warning(run_id):
    return data_access.early_warning_results(
        run_id,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_evidence_summary(run_id):
    return data_access.evidence_summary(
        run_id,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_evidence_choices(run_id, scope_type):
    return data_access.evidence_bundle_choices(
        run_id,
        scope_type,
        1000,
        DB,
        STREAMLIT_ROLE,
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_evidence_detail(evidence_bundle_id):
    return data_access.evidence_bundle_detail(
        evidence_bundle_id,
        DB,
        STREAMLIT_ROLE,
    )


def render_overview(run_id):
    st.subheader("Executive Overview")

    metrics = cached_overview(run_id)

    if metrics.empty:
        st.warning("No Gold metrics are available for this run.")
        return

    row = metrics.iloc[0]

    first = st.columns(5)

    first[0].metric(
        "Transactions",
        fmt_int(row["transaction_rows"]),
    )
    first[1].metric(
        "Settlements",
        fmt_int(row["settlement_rows"]),
    )
    first[2].metric(
        "Reconciliation Cases",
        fmt_int(row["reconciliation_cases"]),
    )
    first[3].metric(
        "Matched",
        fmt_int(row["matched_cases"]),
    )
    first[4].metric(
        "Exceptions",
        fmt_int(row["exception_cases"]),
    )

    second = st.columns(3)

    second[0].metric(
        "Exception Value at Risk",
        fmt_money(row["value_at_risk"]),
    )
    second[1].metric(
        "DQ Failed Records",
        fmt_int(row["dq_failed_records"]),
    )
    second[2].metric(
        "Flagged Early Warnings",
        fmt_int(row["flagged_early_warnings"]),
    )

    st.markdown("#### Reconciliation Exception Breakdown")

    statuses = cached_statuses(run_id)

    if not statuses.empty:
        exception_chart_data = statuses[
            statuses["is_exception"] == True
        ].copy()

        if not exception_chart_data.empty:
            exception_chart_data = exception_chart_data.copy()
            exception_chart_data["status_label"] = (
                exception_chart_data["status"]
                .str.replace("_", " ", regex=False)
                .str.title()
            )
            exception_chart_data["case_count"] = pd.to_numeric(
                exception_chart_data["case_count"]
            )

            exception_chart = (
                alt.Chart(exception_chart_data)
                .mark_bar()
                .encode(
                    x=alt.X(
                        "case_count:Q",
                        title="Cases",
                    ),
                    y=alt.Y(
                        "status_label:N",
                        sort="-x",
                        title=None,
                        axis=alt.Axis(labelLimit=260),
                    ),
                    tooltip=[
                        alt.Tooltip(
                            "status:N",
                            title="Status",
                        ),
                        alt.Tooltip(
                            "case_count:Q",
                            title="Cases",
                            format=",",
                        ),
                        alt.Tooltip(
                            "value_at_risk:Q",
                            title="Value at Risk",
                            format="$,.2f",
                        ),
                    ],
                )
                .properties(height=320)
            )

            st.altair_chart(
                exception_chart,
                width="stretch",
            )

        st.markdown("#### Full Reconciliation Status Table")

        display = statuses.copy()
        display["case_count"] = display[
            "case_count"
        ].map(fmt_int)
        display["value_at_risk"] = display[
            "value_at_risk"
        ].map(fmt_money)

        st.dataframe(
            display,
            width="stretch",
            hide_index=True,
        )

    st.markdown("#### AI Evidence Coverage")

    evidence = cached_evidence_summary(run_id)

    st.dataframe(
        evidence,
        width="stretch",
        hide_index=True,
    )


def render_reconciliation(run_id):
    st.subheader("Reconciliation Operations")

    statuses = cached_statuses(run_id)

    exception_statuses = statuses[
        statuses["is_exception"] == True
    ].copy()

    if not exception_statuses.empty:
        exception_statuses = exception_statuses.copy()
        exception_statuses["status_label"] = (
            exception_statuses["status"]
            .str.replace("_", " ", regex=False)
            .str.title()
        )
        exception_statuses["case_count"] = pd.to_numeric(
            exception_statuses["case_count"]
        )

        chart = (
            alt.Chart(exception_statuses)
            .mark_bar()
            .encode(
                x=alt.X(
                    "case_count:Q",
                    title="Exception Cases",
                ),
                y=alt.Y(
                    "status_label:N",
                    sort="-x",
                    title=None,
                    axis=alt.Axis(labelLimit=260),
                ),
                tooltip=[
                    alt.Tooltip(
                        "status:N",
                        title="Status",
                    ),
                    alt.Tooltip(
                        "case_count:Q",
                        title="Cases",
                        format=",",
                    ),
                    alt.Tooltip(
                        "value_at_risk:Q",
                        title="Value at Risk",
                        format="$,.2f",
                    ),
                ],
            )
            .properties(height=320)
        )

        st.altair_chart(
            chart,
            width="stretch",
        )

    limit = st.slider(
        "Exception rows to load",
        min_value=50,
        max_value=1000,
        value=250,
        step=50,
        key="recon_limit",
    )

    exceptions = cached_exceptions(
        run_id,
        limit,
    )

    if exceptions.empty:
        st.success(
            "No reconciliation exceptions were detected."
        )
        return

    display = exceptions.copy()
    display["value_at_risk"] = display[
        "value_at_risk"
    ].map(fmt_money)

    st.dataframe(
        display,
        width="stretch",
        hide_index=True,
    )

    st.markdown("#### Case Drill-down")

    reconciliation_ids = (
        exceptions["reconciliation_id"]
        .drop_duplicates()
        .tolist()
    )

    selected = st.selectbox(
        "Reconciliation case",
        reconciliation_ids,
        key="recon_case",
    )

    detail = cached_case_detail(selected)

    case = detail["case"]

    if not case.empty:
        st.dataframe(
            case,
            width="stretch",
            hide_index=True,
        )

    left, right = st.columns(2)

    with left:
        st.markdown("**Detected exceptions**")
        st.dataframe(
            detail["exceptions"],
            width="stretch",
            hide_index=True,
        )

    with right:
        st.markdown("**Physical participants**")
        st.dataframe(
            detail["participants"],
            width="stretch",
            hide_index=True,
        )


def render_dq(run_id):
    st.subheader("Data Quality & Early Warning")

    dq = cached_dq(run_id)

    if dq.empty:
        st.warning("No DQ results are available.")
    else:
        failed = dq[dq["records_failed"] > 0]

        total_failed = dq["records_failed"].sum()

        columns = st.columns(3)

        columns[0].metric(
            "DQ Rules",
            fmt_int(len(dq)),
        )
        columns[1].metric(
            "Rules with Failures",
            fmt_int(len(failed)),
        )
        columns[2].metric(
            "Physical Failed Records",
            fmt_int(total_failed),
        )

        if not failed.empty:
            failed_chart = failed.copy()

            failed_chart["rule_label"] = (
                failed_chart["rule_key"]
                .str.replace("_", " ", regex=False)
                .str.title()
            )

            failed_chart["records_failed"] = (
                pd.to_numeric(
                    failed_chart["records_failed"],
                    errors="raise",
                )
                .astype("int64")
            )

            st.bar_chart(
                failed_chart,
                x="rule_label",
                y="records_failed",
                horizontal=True,
                sort="-records_failed",
                width="stretch",
                height=260,
            )

        display = dq.copy()
        display["records_evaluated"] = display[
            "records_evaluated"
        ].map(fmt_int)
        display["records_failed"] = display[
            "records_failed"
        ].map(fmt_int)
        display["failure_rate"] = display[
            "failure_rate"
        ].map(fmt_pct)

        st.dataframe(
            display,
            width="stretch",
            hide_index=True,
        )

    st.markdown("#### Early Warning")

    warning = cached_warning(run_id)

    if warning.empty:
        st.info(
            "No early-warning results are available."
        )
        return

    st.dataframe(
        warning,
        width="stretch",
        hide_index=True,
    )


def render_evidence(run_id):
    st.subheader("Immutable AI Evidence")

    summary = cached_evidence_summary(run_id)

    st.dataframe(
        summary,
        width="stretch",
        hide_index=True,
    )

    scope_labels = {
        "Run summary": "run_summary",
        "DQ rule": "dq_rule",
        "Reconciliation exception":
            "reconciliation_exception_case",
    }

    scope_label = st.selectbox(
        "Evidence type",
        list(scope_labels),
        key="evidence_scope",
    )

    scope_type = scope_labels[scope_label]

    choices = cached_evidence_choices(
        run_id,
        scope_type,
    )

    if choices.empty:
        st.info(
            "No evidence bundles are available "
            "for this scope."
        )
        return

    choice_map = {
        int(row.evidence_bundle_id):
            row.scope_description
        for row in choices.itertuples()
    }

    bundle_id = st.selectbox(
        "Evidence bundle",
        list(choice_map),
        format_func=lambda value:
            choice_map[value],
        key="evidence_bundle",
    )

    detail = cached_evidence_detail(bundle_id)

    if detail.empty:
        return

    row = detail.iloc[0]

    st.caption(
        f"SHA-256: {row['bundle_hash']}"
    )

    st.json(row["payload"])


def render_copilot(run_id):
    st.subheader("Operations Copilot")

    st.caption(
        "The Copilot consumes only immutable evidence bundles. "
        "It does not determine or overwrite deterministic "
        "DQ/reconciliation classifications."
    )

    tasks = {
        "Executive summary":
            (
                "exec_summary",
                "run_summary",
                "Summarize this reconciliation run for an "
                "operations manager.",
            ),
        "DQ investigation":
            (
                "dq_investigation",
                "dq_rule",
                "Explain this DQ result and the operational "
                "impact supported by the evidence.",
            ),
        "Reconciliation root cause":
            (
                "recon_root_cause",
                "reconciliation_exception_case",
                "Explain this reconciliation exception using "
                "only the persisted evidence.",
            ),
        "Rule recommendation":
            (
                "rule_recommendation",
                "dq_rule",
                "Propose a DQ rule for human review based "
                "only on this evidence.",
            ),
    }

    label = st.selectbox(
        "Copilot task",
        list(tasks),
        key="copilot_task",
    )

    task_type, scope_type, default_question = (
        tasks[label]
    )

    choices = cached_evidence_choices(
        run_id,
        scope_type,
    )

    if choices.empty:
        st.warning(
            "No compatible evidence bundle is available."
        )
        return

    choice_map = {
        int(row.evidence_bundle_id):
            row.scope_description
        for row in choices.itertuples()
    }

    evidence_bundle_id = st.selectbox(
        "Evidence bundle",
        list(choice_map),
        format_func=lambda value:
            choice_map[value],
        key="copilot_bundle",
    )

    question = st.text_area(
        "Question",
        value=default_question,
        max_chars=4000,
        key="copilot_question",
    )

    model_name = os.getenv(
        "RECONCILEIQ_OPENAI_MODEL"
    )
    api_key_present = bool(
        os.getenv("OPENAI_API_KEY")
    )

    status_cols = st.columns(2)

    status_cols[0].metric(
        "Model configured",
        "Yes" if model_name else "No",
    )
    status_cols[1].metric(
        "API key configured",
        "Yes" if api_key_present else "No",
    )

    if model_name:
        st.caption(
            f"Configured model: {model_name}"
        )

    can_run = bool(
        model_name
        and api_key_present
        and question.strip()
    )

    if not can_run:
        st.info(
            "To run the live Copilot, set "
            "RECONCILEIQ_OPENAI_MODEL and OPENAI_API_KEY "
            "in the environment that launches Streamlit."
        )

    if st.button(
        "Run Copilot",
        type="primary",
        disabled=not can_run,
    ):
        try:
            with st.spinner(
                "Analyzing immutable evidence..."
            ):
                provider = OpenAIResponsesProvider(
                    model=model_name
                )

                result = run_copilot(
                    evidence_bundle_id=
                        evidence_bundle_id,
                    task_type=task_type,
                    question=question,
                    provider=provider,
                    db_connection_string=DB,
                    execution_role=COPILOT_ROLE,
                )

            response = result["response"]

            st.success(
                "Copilot response persisted with "
                "evidence lineage."
            )

            st.markdown("#### Answer")
            st.write(response["answer"])

            st.metric(
                "Evidence Support",
                response["evidence_support"],
            )

            st.markdown("**Supporting facts**")
            for fact in response[
                "supporting_facts"
            ]:
                st.write(f"- {fact}")

            st.markdown("**Recommended actions**")
            for action in response[
                "recommended_actions"
            ]:
                st.write(f"- {action}")

            st.markdown("**Limitations**")
            for limitation in response[
                "limitations"
            ]:
                st.write(f"- {limitation}")

            if (
                task_type == "rule_recommendation"
                and "rule_recommendation"
                in response
            ):
                st.markdown(
                    "#### Proposed Rule — Human Review Required"
                )
                st.json(
                    response["rule_recommendation"]
                )

            st.caption(
                f"Response ID: {result['response_id']} | "
                f"Evidence SHA-256: "
                f"{result['bundle_hash']}"
            )

        except Exception as exc:
            st.error(
                f"Copilot request failed: {exc}"
            )


def main():
    st.title("ReconcileIQ")
    st.caption(
        "AI Data Quality & Reconciliation Copilot"
    )

    try:
        runs = cached_runs()
    except Exception as exc:
        st.error(
            f"Unable to load ReconcileIQ reporting data: {exc}"
        )
        return

    if runs.empty:
        st.warning(
            "No Gold pipeline runs are available."
        )
        return

    run_ids = runs["run_id"].astype(int).tolist()

    with st.sidebar:
        st.header("Run Context")

        selected_run = st.selectbox(
            "Pipeline run",
            run_ids,
            key="selected_run",
        )

        selected_row = runs[
            runs["run_id"] == selected_run
        ].iloc[0]

        st.write(
            f"Business date: "
            f"**{selected_row['business_date']}**"
        )

        st.write(
            "Pipeline status: "
            + (
                "**SUCCESS**"
                if selected_row["success_flag"]
                else "**NOT SUCCESSFUL**"
            )
        )

        st.caption(
            "Dashboard role: "
            "reconcileiq_streamlit (read-only)"
        )

        if st.button("Refresh data"):
            st.cache_data.clear()
            st.rerun()

    tabs = st.tabs(
        [
            "Overview",
            "Reconciliation",
            "Data Quality",
            "AI Evidence",
            "Copilot",
        ]
    )

    with tabs[0]:
        render_overview(selected_run)

    with tabs[1]:
        render_reconciliation(selected_run)

    with tabs[2]:
        render_dq(selected_run)

    with tabs[3]:
        render_evidence(selected_run)

    with tabs[4]:
        render_copilot(selected_run)


if __name__ == "__main__":
    main()
