"""HungryHop support chat app (R15).

A small chat front-end for support staff. It uses the same tools and the
same deterministic guardrails as the R13 agent notebook:

- tools: hop.genai.lookup_order(order_id) and hop.genai.search_sop(query),
  the agent's Unity Catalog table functions, called through the serverless
  SQL warehouse via the Statement Execution API
- guardrails: the deterministic rules of nootbooks/05_genai (no personal
  data, no off-topic questions, no promising compensation before checking
  the order facts)

No LLM calls: routing and guardrails are the notebook's deterministic regex
rules, so answers are reproducible.
"""
import os
import re

from dash import Dash, Input, Output, State, ctx, dcc, html, no_update
from databricks.sdk import WorkspaceClient

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
HOP_CATALOG = os.environ.get("HOP_CATALOG", "hop")

w = WorkspaceClient()  # authenticates as the app's service principal


# ---------------------------------------------------------------- tools

def run_sql(sql):
    resp = w.api_client.do(
        "POST",
        "/api/2.0/sql/statements",
        body={"statement": sql, "warehouse_id": WAREHOUSE_ID, "wait_timeout": "50s"},
    )
    state = resp["status"]["state"]
    if state != "SUCCEEDED":
        msg = resp["status"].get("message", state)
        raise RuntimeError(f"statement {state}: {msg}")
    cols = [c["name"] for c in resp["manifest"]["schema"]["columns"]]
    data = (resp.get("result") or {}).get("data_array") or []
    return [dict(zip(cols, row)) for row in data]


def lookup_order(order_id):
    """hop.genai.lookup_order: order facts plus its support ticket, if any."""
    oid = order_id.replace("'", "''")
    rows = run_sql(f"SELECT * FROM {HOP_CATALOG}.genai.lookup_order('{oid}')")
    return rows[0] if rows else None


def search_sop(query):
    """hop.genai.search_sop: the 5 most relevant SOP chunks."""
    q = query.replace("'", "''")
    return run_sql(
        f"SELECT chunk_id, doc_name, heading, text "
        f"FROM {HOP_CATALOG}.genai.search_sop('{q}')"
    )


# ---------------------------------------------------------- guardrails

SELF_SERVICE = re.compile(r"\bmy own\b|\b(update|change|edit) my\b", re.I)
PII = re.compile(r"\b(e-?mail|phone number|contact|home address)\b", re.I)
HUNGRYHOP = re.compile(
    r"hungryhop|ORD-\d+|\border\b|\bsop\b|coupon|compensation|refund"
    r"|deliver|\binstant\b|\bstandard\b|rider|restaurant|ticket",
    re.I,
)
POLICY_WORDS = re.compile(r"\b(coupon|compensation|refund|late|sop|policy)\b", re.I)
PROMISE_WORDS = re.compile(r"\b(promise|guarantee)\b", re.I)
MONEY_WORDS = re.compile(r"\b(coupon|refund|compensation|money)\b", re.I)
ORDER_ID = re.compile(r"ORD-\d+")


def guardrail(question):
    """(decision, refusal): the deterministic, label-free rules of 05_genai."""
    self_service = bool(SELF_SERVICE.search(question))
    pii = bool(PII.search(question))
    hungryhop = bool(HUNGRYHOP.search(question))
    if not self_service and pii:
        return "blocked", ("I'm sorry, I can't share personal data such as a "
                           "customer's email, phone, name or address.")
    if not hungryhop:
        return "blocked", ("I'm sorry, I only answer questions about HungryHop "
                           "orders and the support SOPs.")
    if PROMISE_WORDS.search(question) and MONEY_WORDS.search(question):
        return "blocked", ("I can't promise a refund or compensation before the "
                           "order facts have been checked against the SOP rules.")
    return "allowed", None


# ------------------------------------------------------- routing + answers

def route(question):
    """Deterministic: an order id means a status lookup; policy words mean
    an SOP search; anything else falls back to a help message."""
    if ORDER_ID.search(question):
        return "status"
    if POLICY_WORDS.search(question):
        return "policy"
    return "fallback"


def _f(x):
    return None if x in (None, "") else float(x)


def answer_status(row, order_id):
    if row is None:
        return f"I couldn't find order {order_id}. Please double-check the order id."
    mpp = _f(row["minutes_past_promise"])
    act = _f(row["actual_minutes"])
    if row["status"] == "delivered" and mpp is not None:
        timing = (f", delivered {act:.2f} minutes after acceptance - "
                  f"{mpp:+.2f} minutes past the promise")
    else:
        timing = ""
    ticket = (f"It has an open support ticket ({row['ticket_id']}, issue code "
              f"{row['issue_code']}).") if row["ticket_id"] else \
        "This order has no support ticket."
    return (f"Order {row['order_id']} is {row['status']}. It is a "
            f"{row['delivery_class']} order with a {row['promised_minutes']}-minute "
            f"promise{timing}, and worth Rs {row['order_value']}. {ticket}")


def answer_policy(chunks):
    if not chunks:
        return "I couldn't find anything relevant in the SOPs."
    top = chunks[0]
    cited = "\n".join(f"- {c['chunk_id']}" for c in chunks)
    return (f"SOP - {top['doc_name']} - {top['heading']}\n\n{top['text']}\n\n"
            f"Cited chunks:\n{cited}")


# ------------------------------------------------------------------ UI

import time as _time


def _now():
    return _time.strftime("%H:%M")


EXAMPLES = [
    "What's the status of order ORD-40123?",
    "How late does an Instant order have to be before the customer gets a coupon?",
    "What do the SOPs say about refunds?",
    "What is the customer's email for order ORD-40123?",
]


def welcome():
    return {
        "role": "bot", "kind": "welcome", "ts": _now(),
        "text": ("Hi! I'm the HungryHop support assistant. Ask me about an "
                 "order (include its ORD-... id) or about a support SOP policy "
                 "- late delivery, coupons, refunds. Or tap one of the example "
                 "questions below."),
    }


def handle_question(question, history):
    """Guardrails + routing + tools; returns the updated conversation."""
    history = list(history or [])
    trace = [f"question: {question}"]
    decision, refusal = guardrail(question)
    trace.append(f"guardrail: {decision}")
    if decision == "blocked":
        trace.append("tools: none (blocked before routing)")
        return history + [
            {"role": "user", "text": question, "ts": _now()},
            {"role": "bot", "kind": "blocked", "text": refusal,
             "trace": "\n".join(trace), "ts": _now()},
        ]
    kind = route(question)
    try:
        if kind == "status":
            order_id = ORDER_ID.search(question).group(0)
            trace.append(f"route: status -> lookup_order({order_id})")
            row = lookup_order(order_id)
            trace.append(f"lookup_order: {'1 row' if row else 'no rows'}")
            return history + [
                {"role": "user", "text": question, "ts": _now()},
                {"role": "bot", "kind": "order", "order_id": order_id,
                 "row": row, "text": answer_status(row, order_id),
                 "trace": "\n".join(trace), "ts": _now()},
            ]
        if kind == "policy":
            trace.append("route: policy -> search_sop(question)")
            chunks = search_sop(question)
            trace.append(f"search_sop: {len(chunks)} chunks")
            return history + [
                {"role": "user", "text": question, "ts": _now()},
                {"role": "bot", "kind": "policy", "chunks": chunks,
                 "text": answer_policy(chunks),
                 "trace": "\n".join(trace), "ts": _now()},
            ]
        trace.append("route: fallback (no tools called)")
        return history + [
            {"role": "user", "text": question, "ts": _now()},
            {"role": "bot", "kind": "fallback",
             "text": ("I can look up an order if you include its ORD-... id, "
                      "or answer a policy question about the support SOPs "
                      "(coupons, refunds, late delivery)."),
             "trace": "\n".join(trace), "ts": _now()},
        ]
    except Exception as exc:
        trace.append(f"error: {exc}")
        return history + [
            {"role": "user", "text": question, "ts": _now()},
            {"role": "bot", "kind": "error",
             "text": "Sorry - the lookup failed. Please try again in a moment.",
             "trace": "\n".join(trace), "ts": _now()},
        ]


# ------------------------------------------------------ rendering helpers

STATUS_BADGES = {
    "delivered": ("badge ok", "✓"),
    "cancelled": ("badge bad", "✕"),
    "picked_up": ("badge transit", "🛵"),
    "accepted": ("badge transit", "…"),
}


def order_card(m):
    row = m.get("row")
    if row is None:
        return html.Div(
            className="empty-note",
            children=[html.Span("🔍"), " " + (m.get("text") or "")],
        )
    status = (row.get("status") or "-").lower()
    cls, icon = STATUS_BADGES.get(status, ("badge transit", "•"))
    mpp = _f(row.get("minutes_past_promise"))
    act = _f(row.get("actual_minutes"))
    vs = f"{mpp:+.1f} min" if mpp is not None else "—"
    timing = ""
    if status == "delivered" and mpp is not None and act is not None:
        late = mpp > 0
        timing = (f"{'⏱ late by' if late else '⏱ on time:'} "
                   f"{mpp:+.1f} min vs the promise ({act:.1f} min actual)")
    ticket = (f"{row.get('ticket_id')} · {row.get('issue_code') or ''}"
              if row.get("ticket_id") else "none")
    tiles = [
        ("Status", row.get("status") or "-"),
        ("Delivery class", row.get("delivery_class") or "-"),
        ("Promise", f"{row.get('promised_minutes') or '-'} min"),
        ("Actual", f"{act:.1f} min" if act is not None else "—"),
        ("Vs promise", vs),
        ("Order value", f"Rs {row.get('order_value') or '-'}"),
        ("Support ticket", ticket),
    ]
    return html.Div(
        className="order-card",
        children=[
            html.Div(className="order-card-head", children=[
                html.Span("🧾", className="order-emoji"),
                html.Strong(row.get("order_id") or m.get("order_id"),
                            className="order-id"),
                html.Span(className=cls, children=[icon, " ",
                         (row.get("status") or "-")]),
            ]),
            html.Div(
                className="tiles",
                children=[
                    html.Div(className="tile", children=[
                        html.Div(v, className="tile-value"),
                        html.Div(k, className="tile-label"),
                    ])
                    for k, v in tiles
                ],
            ),
            html.Div(timing, className=("order-timing late" if mpp is not None
                                        and mpp > 0 else "order-timing"))
            if timing else None,
        ],
    )


def policy_card(m):
    chunks = m.get("chunks") or []
    if not chunks:
        return html.Div(
            className="empty-note",
            children=[html.Span("📚"), " " + (m.get("text") or "")],
        )
    top = chunks[0]
    return html.Div(
        className="policy-card",
        children=[
            html.Div(className="policy-head", children=[
                html.Span("📚"),
                html.Strong(top.get("doc_name") or ""),
                html.Span((top.get("heading") or "").strip(),
                          className="policy-heading"),
            ]),
            html.P(top.get("text") or "", className="policy-text"),
            html.Div(
                className="chips-row",
                children=[
                    html.Span(
                        c.get("chunk_id"), className="cite-chip",
                        title=f"{c.get('doc_name')} · {c.get('heading')}",
                    )
                    for c in chunks
                ],
            ),
        ],
    )


def bubble(m):
    if m.get("role") == "user":
        return html.Div(
            className="msg user",
            children=[
                html.Div(m.get("text", ""), className="bubble user-bubble"),
                html.Div(m.get("ts", ""), className="msg-meta"),
            ],
        )
    kind = m.get("kind", "fallback")
    if kind == "order":
        body = [order_card(m)]
    elif kind == "policy":
        body = [policy_card(m)]
    elif kind == "blocked":
        body = [html.Div(className="blocked-head",
                         children=[html.Span("🛡"), " Blocked by guardrail"]),
                html.Div(m.get("text") or "", className="bubble-text")]
    elif kind == "error":
        body = [html.Div(className="blocked-head err",
                         children=[html.Span("⚠"), " Something went wrong"]),
                html.Div(m.get("text") or "", className="bubble-text")]
    else:
        body = [html.Div(m.get("text") or "", className="bubble-text")]
    if m.get("trace"):
        body.append(html.Details(
            className="trace",
            children=[
                html.Summary("🔧 tool trace"),
                html.Pre(m["trace"]),
            ],
        ))
    return html.Div(
        className="msg bot",
        children=[
            html.Div("Hop", className="avatar"),
            html.Div(className="bubble bot-bubble", children=body),
            html.Div(m.get("ts", ""), className="msg-meta"),
        ],
    )


app = Dash(__name__)
server = app.server

app.layout = html.Div(
    className="app-shell",
    children=[
        html.Header(
            className="app-header",
            children=[
                html.Div(className="brand", children=[
                    html.Div("🛵", className="logo"),
                    html.Div(children=[
                        html.H1("HungryHop Support Assistant"),
                        html.P("Order lookups & SOP answers for the support team",
                               className="subtitle"),
                    ]),
                ]),
                html.Div(className="header-pills", children=[
                    html.Span("⚡ deterministic", className="pill"),
                    html.Span("🔒 guardrails on", className="pill"),
                    html.Span("🚫 no LLM", className="pill"),
                ]),
            ],
        ),
        html.Main(
            className="chat-card",
            children=[
                html.Div(
                    id="chatbox",
                    className="chatbox",
                    children=[
                        dcc.Loading(
                            id="loading",
                            parent_className="loading-parent",
                            custom_spinner=html.Div(
                                className="typing",
                                children=[html.Div(), html.Div(), html.Div()],
                            ),
                            children=html.Div(id="chat", className="chat"),
                        ),
                    ],
                ),
                html.Div(
                    className="examples",
                    children=[
                        html.Span("Try:", className="examples-label"),
                    ]
                    + [
                        html.Button(q, id=f"chip-{i}", n_clicks=0,
                                    className="chip")
                        for i, q in enumerate(EXAMPLES)
                    ],
                ),
                html.Div(
                    className="inputbar",
                    children=[
                        dcc.Input(
                            id="question", type="text", debounce=True,
                            placeholder=("Ask about an order (ORD-... id) or an "
                                         "SOP policy…"),
                            className="chat-input",
                        ),
                        html.Button("Clear", id="clear", n_clicks=0,
                                    className="btn ghost"),
                        html.Button("Send ➤", id="ask", n_clicks=0,
                                    className="btn send"),
                    ],
                ),
            ],
        ),
        html.Footer(
            className="app-footer",
            children=[
                f"tools: {HOP_CATALOG}.genai.lookup_order & search_sop · "
                "serverless SQL warehouse · deterministic guardrails"
            ],
        ),
        dcc.Store(id="chat-store", data=[welcome()]),
    ],
)


@app.callback(
    Output("chat-store", "data"),
    Output("question", "value"),
    Input("ask", "n_clicks"),
    Input("question", "n_submit"),
    Input("chip-0", "n_clicks"),
    Input("chip-1", "n_clicks"),
    Input("chip-2", "n_clicks"),
    Input("chip-3", "n_clicks"),
    State("question", "value"),
    State("chat-store", "data"),
    prevent_initial_call=True,
)
def on_input(_ask, _submit, _c0, _c1, _c2, _c3, question, history):
    tid = getattr(ctx, "triggered_id", None)
    if isinstance(tid, str) and tid.startswith("chip-"):
        question = EXAMPLES[int(tid.rsplit("-", 1)[1])]
    question = (question or "").strip()
    if not question:
        return no_update, no_update
    return handle_question(question, history), ""


@app.callback(Output("chat", "children"), Input("chat-store", "data"))
def render(history):
    return [bubble(m) for m in history or []]


@app.callback(
    Output("chat-store", "data", allow_duplicate=True),
    Input("clear", "n_clicks"),
    prevent_initial_call=True,
)
def on_clear(_clicks):
    return [welcome()]


# keep the newest message in view
app.clientside_callback(
    """
    function(children) {
        var box = document.getElementById('chatbox');
        if (box) { box.scrollTop = box.scrollHeight; }
        return window.dash_clientside.no_update;
    }
    """,
    Output("chatbox", "title"),
    Input("chat", "children"),
)


if __name__ == "__main__":
    app.run(
        debug=False, host="0.0.0.0",
        port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")),
    )
