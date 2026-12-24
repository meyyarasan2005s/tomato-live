"""Support assistant. Facts only ever come from the tools below, scoped to the caller.

Without ANTHROPIC_API_KEY the same tools are called by a deterministic router.
With a key, the model drives the tool calls and its reply is checked; a reply that
names a status the order is not in is discarded in favour of the templated one.
"""
import asyncio
import json
import logging
import re
import urllib.request

from . import config, delays, store
from .errors import ApiError

log = logging.getLogger("support")

SAY = {"PLACED": "has been placed and is waiting for the restaurant to accept it",
       "ACCEPTED": "has been accepted and the restaurant is preparing it",
       "READY": "is ready at the restaurant",
       "PICKED_UP": "has been picked up and is on its way to you",
       "DELIVERED": "has been delivered",
       "CANCELLED": "was cancelled"}

TOOLS = [
    {"name": "get_order", "description": "Live status, ETA and rider position of one order",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_delay_analysis", "description": "Whether an order is late and the recorded reason",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "list_my_orders", "description": "The customer's recent order ids and statuses",
     "input_schema": {"type": "object", "properties": {}}},
]


class Toolbox:
    def __init__(self, r, user):
        self.r, self.user, self.calls = r, user, []

    async def _order(self, order_id):
        o = await self.r.hgetall("order:" + str(order_id))
        if not o or (self.user["role"] == "customer" and o["customer_id"] != self.user["id"]):
            raise ApiError(404, "ORDER_NOT_FOUND", "No such order")
        return o

    async def run(self, name, args):
        self.calls.append({"tool": name, "input": args})
        if name == "list_my_orders":
            ids = await self.r("ZREVRANGE", f"customer:{self.user['id']}:orders", 0, 9)
            return [{"order_id": i, "status": await self.r("HGET", "order:" + i, "status")} for i in ids]
        o = await self._order(args.get("order_id"))
        if name == "get_order":
            v = await store.order_view(self.r, o)
            keys = ("id", "status", "payment_status", "eta_seconds", "rider_id", "rider_location", "timeline")
            return {k: v[k] for k in keys}
        if name == "get_delay_analysis":
            d = delays.classify(o)
            d["reason_text"] = TEXT_FOR(d["reason"])
            d["promised_by"] = store.iso(d["promised_by"])
            return d
        raise ApiError(400, "UNKNOWN_TOOL", name)


def TEXT_FOR(code):
    return delays.TEXT.get(code, "nothing has run over its expected time")


def compose(question: str, order: dict, delay: dict) -> str:
    ref = order["id"]
    text = f"Order {ref} {SAY[order['status']]}."
    if order["status"] == "READY":
        text += " A rider is assigned." if order["rider_id"] else " We are still finding a rider."
    if order["payment_status"] == "PENDING" and order["status"] == "PLACED":
        text += " Payment is not confirmed yet."
    if order["eta_seconds"]:
        text += f" Estimated arrival in about {max(1, round(order['eta_seconds'] / 60))} minutes."
    if re.search(r"\b(why|late|delay|delayed|slow|long)\b", question, re.I):
        if delay["reason"] == "ON_TRACK":
            text += (" It is past the promised time, but the records do not show a specific cause."
                     if delay["late"] else " Our records show no delay so far.")
        else:
            lead = "It is late because" if delay["late"] else "It is not past the promised time, but"
            text += f" {lead} {delay['reason_text']}."
    return text


def grounded(answer: str, status: str) -> bool:
    """Reject replies that claim a state the order is not in."""
    low = answer.lower()
    claims = {"DELIVERED": r"\b(delivered|arrived)\b", "PICKED_UP": r"picked[ _-]?up|on (its|the) way|out for delivery",
              "CANCELLED": r"\bcancell?ed\b", "READY": r"\bready\b", "ACCEPTED": r"\b(accepted|preparing|being prepared)\b"}
    return all(state == status for state, rx in claims.items() if re.search(rx, low))


def _post(payload: dict) -> dict:
    req = urllib.request.Request(config.ANTHROPIC_URL, json.dumps(payload).encode(), {
        "content-type": "application/json", "x-api-key": config.ANTHROPIC_API_KEY,
        "anthropic-version": "2023-06-01"})
    with urllib.request.urlopen(req, timeout=15) as res:
        return json.load(res)


async def llm_answer(box: Toolbox, question: str, order_id: str) -> str | None:
    system = ("You are Tomato's order support agent. Use the tools to look up facts. State only what they "
              "return; never guess a status, time or cause. Mention only the order's current status. "
              "Reply in at most 3 sentences.")
    messages = [{"role": "user", "content": f"Order id: {order_id}\nQuestion: {question}"}]
    looked_up = False
    for _ in range(4):
        res = await asyncio.to_thread(_post, {"model": config.ANTHROPIC_MODEL, "max_tokens": 400,
                                              "system": system, "tools": TOOLS, "messages": messages})
        uses = [b for b in res["content"] if b["type"] == "tool_use"]
        if not uses:
            text = " ".join(b["text"] for b in res["content"] if b["type"] == "text").strip()
            return text if looked_up else None
        results = []
        for u in uses:
            try:
                out, bad = await box.run(u["name"], u["input"]), False
                looked_up = True
            except ApiError as e:
                out, bad = e.body(), True
            results.append({"type": "tool_result", "tool_use_id": u["id"],
                            "content": json.dumps(out), "is_error": bad})
        messages += [{"role": "assistant", "content": res["content"]}, {"role": "user", "content": results}]
    return None


async def ask(r, user, question: str, order_id: str | None) -> dict:
    box = Toolbox(r, user)
    if not order_id:
        mine = await box.run("list_my_orders", {})
        if not mine:
            return {"answer": "I can't find any orders on your account.", "order_id": None, "status": None,
                    "delay_reason": None, "source": "rules", "tool_calls": box.calls}
        active = [m for m in mine if m["status"] not in ("DELIVERED", "CANCELLED")]
        order_id = (active or mine)[0]["order_id"]
    order = await box.run("get_order", {"order_id": order_id})
    delay = await box.run("get_delay_analysis", {"order_id": order_id})
    answer, source = compose(question, order, delay), "rules"
    if config.ANTHROPIC_API_KEY:
        try:
            text = await llm_answer(box, question, order_id)
            fresh = (await store.order_view(r, await box._order(order_id)))["status"]
            if text and grounded(text, fresh) and fresh == order["status"]:
                answer, source = text, "llm"
        except Exception:
            log.exception("LLM unavailable, using templated answer")
    return {"answer": answer, "order_id": order_id, "status": order["status"],
            "delay_reason": delay["reason"], "late": delay["late"], "source": source, "tool_calls": box.calls}
