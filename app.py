from pathlib import Path
import json
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

HANDOVER_REF = "NOC-5686"
app = FastAPI(title="DigiPlus NOC Console", version="1.0", docs_url=None, redoc_url=None, openapi_url=None)
DATA_FILE = Path("output/dashboard.json")

def load_data():
    if not DATA_FILE.exists():
        raise FileNotFoundError("Run pipeline.py first.")
    return json.loads(DATA_FILE.read_text(encoding="utf-8"))

@app.get("/", response_class=HTMLResponse)
def home():
    return Path("web/index.html").read_text(encoding="utf-8")

@app.get("/api/dashboard")
def dashboard():
    try:
        data = load_data()
    except FileNotFoundError as exc:
        return JSONResponse(status_code=503, content={"handover_ref": HANDOVER_REF, "error": str(exc)})
    data["handover_ref"] = HANDOVER_REF
    return data

@app.get("/api/incidents")
def incidents():
    try:
        data = load_data()
    except FileNotFoundError as exc:
        return JSONResponse(status_code=503, content={"handover_ref": HANDOVER_REF, "error": str(exc)})
    return {"handover_ref": HANDOVER_REF, "incidents": data["incidents"]}

@app.get("/api/sleeping-cells")
def sleeping_cells():
    try:
        data = load_data()
    except FileNotFoundError as exc:
        return JSONResponse(status_code=503, content={"handover_ref": HANDOVER_REF, "error": str(exc)})
    return {"handover_ref": HANDOVER_REF, "sleeping_cells": data["sleeping_cells"]}