"""OpenAPI 3.1 document generated from the pydantic request models."""
from . import schemas

# method, path, summary, roles, body model
ROUTES = [
    ("post", "/api/auth/register", "Create an account", None, schemas.Register),
    ("post", "/api/auth/login", "Get a JWT", None, schemas.Login),
    ("post", "/api/orders", "Create order (Idempotency-Key required)", "customer", schemas.CreateOrder),
    ("get", "/api/orders/{id}", "Get an order", "customer, restaurant, rider, admin", None),
    ("post", "/api/orders/{id}/status", "Move an order through its states", "customer, restaurant, rider, admin", schemas.StatusChange),
    ("get", "/api/orders/{id}/track", "SSE stream of status, location and ETA (?token= allowed)", "customer, restaurant, rider, admin", None),
    ("post", "/api/riders/{id}/location", "Location ping (every 5 s)", "rider", schemas.Point),
    ("get", "/api/riders/{id}/offers", "Pending offers", "rider, admin", None),
    ("post", "/api/riders/{id}/offers/{offerId}/accept", "Accept an offer", "rider", None),
    ("post", "/api/riders/{id}/offers/{offerId}/reject", "Reject an offer", "rider", None),
    ("get", "/api/riders/{id}/route", "Planned stops, including batched orders", "rider, admin", None),
    ("post", "/api/payments/webhook", "Signed payment webhook (X-Signature)", None, schemas.Webhook),
    ("post", "/api/support/ask", "Ask about an order", "customer, admin", schemas.Ask),
    ("get", "/api/ops/delays", "Delay reasons across recent orders", "admin", None),
    ("get", "/api/ops/overview", "Queue depth, riders online, surge flag, invariant check", "admin", None),
    ("post", "/api/eval/actors", "Test fixtures (only when ENABLE_EVAL=true)", None, schemas.Actors),
    ("get", "/healthz", "Health check", None, None),
]


def document() -> dict:
    paths, components = {}, {}
    error = {"type": "object", "properties": {"error": {"type": "object", "properties": {
        "code": {"type": "string"}, "message": {"type": "string"}, "details": {}}}}}
    for method, path, summary, roles, model in ROUTES:
        op = {"summary": summary, "tags": [path.split("/")[2] if "/api/" in path else "system"],
              "responses": {"200": {"description": "Success"}, "4XX": {
                  "description": "Error", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}}}}
        params = [{"name": p[1:-1], "in": "path", "required": True, "schema": {"type": "string"}}
                  for p in path.split("/") if p.startswith("{")]
        if path == "/api/orders":
            params.append({"name": "Idempotency-Key", "in": "header", "required": True, "schema": {"type": "string"}})
            op["responses"]["201"] = op["responses"].pop("200")
        if path.endswith("webhook"):
            params.append({"name": "X-Signature", "in": "header", "required": True, "schema": {"type": "string"}})
        if params:
            op["parameters"] = params
        if roles:
            op["security"] = [{"bearer": []}]
            op["description"] = "Roles: " + roles
        if model:
            schema = model.model_json_schema(ref_template="#/components/schemas/{model}")
            components.update(schema.pop("$defs", {}))
            components[model.__name__] = schema
            op["requestBody"] = {"required": True, "content": {"application/json": {
                "schema": {"$ref": f"#/components/schemas/{model.__name__}"}}}}
        paths.setdefault(path, {})[method] = op
    components["Error"] = error
    return {"openapi": "3.1.0", "info": {"title": "Tomato Live", "version": "1.0.0"}, "paths": paths,
            "components": {"schemas": components, "securitySchemes": {
                "bearer": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}}}}


DOCS_HTML = """<!doctype html><html><head><meta charset="utf-8"><title>Tomato Live API</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"></head>
<body><div id="ui"></div><script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
<script>SwaggerUIBundle({url:"/openapi.json",dom_id:"#ui"})</script></body></html>"""
