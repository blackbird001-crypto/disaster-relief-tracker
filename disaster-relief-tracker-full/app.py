# disaster_relief_tracker_improved.py
from __future__ import annotations
import json
import math
import os
import sqlite3
from datetime import datetime
from typing import Dict, Any, List, Tuple, Union
from queue import Queue, Empty
from threading import Lock
from pathlib import Path
from werkzeug.utils import secure_filename

from flask import Flask, request, jsonify, Response, stream_with_context, send_from_directory, abort, redirect, url_for
from geopy.distance import geodesic

# ---------- Config ----------
app = Flask(__name__)
DB_PATH = os.environ.get("DRT_DB", "relief_tracker.db")
UPLOAD_DIR = os.environ.get("DRT_UPLOAD_DIR", "uploads")
WRITE_KEY = os.environ.get("DRT_WRITE_KEY", "")  # simple write protection; set to non-empty to require key

os.makedirs(UPLOAD_DIR, exist_ok=True)

# ---------- SSE pub/sub ----------
subscribers: List[Queue] = []
subs_lock = Lock()

def publish(event_type: str, payload: Union[Dict[str, Any], None] = None) -> None:
    evt = {"type": event_type, "ts": datetime.utcnow().isoformat() + "Z"}
    if payload is not None:
        evt["data"] = payload
    with subs_lock:
        for q in list(subscribers):
            try:
                q.put_nowait(evt)
            except Exception:
                pass

def event_stream() -> Any:
    q: Queue = Queue(maxsize=200)
    with subs_lock:
        subscribers.append(q)
    q.put({"type": "hello", "ts": datetime.utcnow().isoformat() + "Z"})
    try:
        while True:
            try:
                evt = q.get(timeout=15)
                yield f"data: {json.dumps(evt)}\n\n"
            except Empty:
                yield "event: ping\ndata: {}\n\n"
    finally:
        with subs_lock:
            try:
                subscribers.remove(q)
            except ValueError:
                pass

# ---------- DB schema ----------
SCHEMA = {
    "resources": """
        CREATE TABLE IF NOT EXISTS resources (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            rtype TEXT NOT NULL,
            quantity INTEGER NOT NULL DEFAULT 0,
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            center_id INTEGER,
            updated_at TEXT NOT NULL
        );
    """,
    "needs": """
        CREATE TABLE IF NOT EXISTS needs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            location_name TEXT,
            people INTEGER NOT NULL DEFAULT 0,
            severity INTEGER NOT NULL DEFAULT 3,
            need_food INTEGER DEFAULT 0,
            need_water INTEGER DEFAULT 0,
            need_medical INTEGER DEFAULT 0,
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            blocked INTEGER DEFAULT 0,
            created_at TEXT NOT NULL
        );
    """,
    "allocations": """
        CREATE TABLE IF NOT EXISTS allocations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            need_id INTEGER NOT NULL,
            resource_id INTEGER NOT NULL,
            rtype TEXT NOT NULL,
            qty_alloc INTEGER NOT NULL,
            distance_km REAL NOT NULL,
            eta_minutes INTEGER NOT NULL,
            created_at TEXT NOT NULL
        );
    """,
    "vehicles": """
        CREATE TABLE IF NOT EXISTS vehicles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            capacity INTEGER NOT NULL,
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            available INTEGER DEFAULT 1
        );
    """,
    "centers": """
        CREATE TABLE IF NOT EXISTS centers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            lat REAL NOT NULL,
            lng REAL NOT NULL
        );
    """,
    "markers": """
        CREATE TABLE IF NOT EXISTS markers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT,
            kind TEXT DEFAULT 'custom',
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            props TEXT,
            attachment TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT
        );
    """,
    "marker_history": """
        CREATE TABLE IF NOT EXISTS marker_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            marker_id INTEGER,
            action TEXT,
            payload TEXT,
            actor TEXT,
            ts TEXT NOT NULL
        );
    """,
}

def db():
    con = sqlite3.connect(DB_PATH, check_same_thread=False)
    con.row_factory = sqlite3.Row
    return con

def init_db():
    con = db()
    cur = con.cursor()
    for sql in SCHEMA.values():
        cur.execute(sql)
    con.commit()
    # seed demo data once
    cur.execute("SELECT COUNT(*) as c FROM centers")
    if cur.fetchone()["c"] == 0:
        centers = [
            ("Central Warehouse", 13.0827, 80.2707),
            ("North Relief Hub", 13.0674, 80.2376),
            ("South Medical Depot", 12.9716, 77.5946),
        ]
        cur.executemany("INSERT INTO centers(name,lat,lng) VALUES(?,?,?)", centers)
        resources = [
            ("Rice Bags", "food", 1200, 13.0827, 80.2707, 1),
            ("Bottled Water", "water", 4000, 13.0674, 80.2376, 2),
            ("First Aid Kits", "medical", 180, 12.9716, 77.5946, 3),
        ]
        now = datetime.utcnow().isoformat()
        cur.executemany(
            "INSERT INTO resources(name,rtype,quantity,lat,lng,center_id,updated_at) VALUES(?,?,?,?,?,?,?)",
            [(n,t,q,lat,lng,c,now) for (n,t,q,lat,lng,c) in resources]
        )
        vehicles = [
            ("Truck-01", 1500, 13.0720, 80.2600, 1),
            ("Truck-02", 1000, 13.0600, 80.2500, 1),
            ("Ambulance-01", 200, 12.9800, 77.6000, 1),
        ]
        cur.executemany("INSERT INTO vehicles(name,capacity,lat,lng,available) VALUES(?,?,?,?,?)", vehicles)
        needs = [
            ("Marina Flood Zone", 600, 4, 1,1,1, 13.0470, 80.2824, 1),
            ("Velachery", 350, 3, 1,1,0, 12.9791, 80.2209, 0),
            ("T Nagar", 500, 2, 1,0,1, 13.0418, 80.2337, 0),
        ]
        now = datetime.utcnow().isoformat()
        cur.executemany(
            """
            INSERT INTO needs(location_name,people,severity,need_food,need_water,need_medical,lat,lng,blocked,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?)
            """,
            [(ln,p,s,nf,nw,nm,lat,lng,blk,now) for (ln,p,s,nf,nw,nm,lat,lng,blk) in needs]
        )
        con.commit()
    con.close()

# ---------- Utilities ----------
def distance_km(a: Tuple[float,float], b: Tuple[float,float]) -> float:
    try:
        return geodesic(a, b).km
    except Exception:
        import math as _m
        lat1, lon1 = map(_m.radians, a)
        lat2, lon2 = map(_m.radians, b)
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        h = _m.sin(dlat/2)**2 + _m.cos(lat1)*_m.cos(lat2)*_m.sin(dlon/2)**2
        return 6371 * 2 * _m.asin(_m.sqrt(h))

def eta_minutes(dist_km: float, avg_kmph: float = 25.0) -> int:
    return max(5, int((dist_km / max(5.0, avg_kmph)) * 60))

def compute_need_score(row: sqlite3.Row) -> float:
    severity_w = 10
    base = row["people"] + severity_w * row["severity"]
    if row["blocked"]:
        base *= 1.15
    need_types = int(row["need_food"]) + int(row["need_water"]) + int(row["need_medical"])
    base *= 1 + (0.05 * max(0, need_types - 1))
    return base

def require_write_key():
    if WRITE_KEY:
        key = request.headers.get("X-API-KEY", "")
        if key != WRITE_KEY:
            abort(403, description="Write access denied (invalid X-API-KEY)")

def log_marker_history(con: sqlite3.Connection, marker_id: int, action: str, payload: Any):
    cur = con.cursor()
    actor = request.headers.get("X-API-KEY") or request.remote_addr or "unknown"
    cur.execute("INSERT INTO marker_history(marker_id,action,payload,actor,ts) VALUES(?,?,?,?,?)",
                (marker_id, action, json.dumps(payload, default=str), actor, datetime.utcnow().isoformat()))
    con.commit()

# ---------- API & SSE endpoints ----------
@app.route("/")
def index():
    return Response(INDEX_HTML, mimetype="text/html")

@app.route("/events")
def events():
    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    }
    return Response(stream_with_context(event_stream()), headers=headers)

# Static uploaded attachments
@app.route("/uploads/<path:filename>")
def uploaded_file(filename):
    return send_from_directory(UPLOAD_DIR, filename)

# Basic resources/needs/vehicles/centers endpoints (reads/writes)
@app.route("/api/resources", methods=["GET","POST"])
def resources():
    con = db(); cur = con.cursor()
    if request.method == "POST":
        if WRITE_KEY: require_write_key()
        data = request.get_json(force=True)
        if not data.get("name") or not data.get("rtype") or data.get("quantity") is None:
            con.close(); return jsonify({"status": "error", "message": "Missing required fields"}), 400
        now = datetime.utcnow().isoformat()
        cur.execute(
            "INSERT INTO resources(name,rtype,quantity,lat,lng,center_id,updated_at) VALUES(?,?,?,?,?,?,?)",
            (
                data.get("name","Unnamed"),
                data.get("rtype","other"),
                int(data.get("quantity",0)),
                float(data["lat"]),
                float(data["lng"]),
                data.get("center_id"),
                now,
            )
        )
        con.commit()
        rid = cur.lastrowid
        cur.execute("SELECT * FROM resources WHERE id=?", (rid,))
        row = dict(cur.fetchone())
        con.close()
        publish("resource_created", row)
        return jsonify(row), 201
    cur.execute("SELECT * FROM resources")
    rows = [dict(r) for r in cur.fetchall()]
    con.close()
    return jsonify(rows)        

@app.route("/api/needs", methods=["GET","POST"])
def needs():
    con = db(); cur = con.cursor()
    if request.method == "POST":
        if WRITE_KEY: require_write_key()
        d = request.get_json(force=True)
        if not d.get("location_name") or d.get("people") is None:
            con.close(); return jsonify({"status": "error", "message": "Missing required fields"}), 400
        now = datetime.utcnow().isoformat()
        cur.execute(
            "INSERT INTO needs(location_name,people,severity,need_food,need_water,need_medical,lat,lng,blocked,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                d.get("location_name"), int(d.get("people",0)), int(d.get("severity",3)),
                int(d.get("need_food",0)), int(d.get("need_water",0)), int(d.get("need_medical",0)),
                float(d["lat"]), float(d["lng"]), int(d.get("blocked",0)), now
            )
        )
        con.commit(); nid = cur.lastrowid
        cur.execute("SELECT * FROM needs WHERE id=?", (nid,))
        row = dict(cur.fetchone())
        con.close()
        publish("need_created", row)
        return jsonify(row), 201
    cur.execute("SELECT * FROM needs")
    rows = [dict(r) for r in cur.fetchall()]
    con.close()
    return jsonify(rows)

@app.route("/api/allocations", methods=["GET"])
def allocations():
    con = db(); cur = con.cursor()
    cur.execute("SELECT * FROM allocations ORDER BY id DESC LIMIT 200")
    rows = [dict(r) for r in cur.fetchall()]
    con.close()
    return jsonify(rows)

@app.route("/api/centers", methods=["GET","POST"])
def centers():
    con = db(); cur = con.cursor()
    if request.method == "POST":
        if WRITE_KEY: require_write_key()
        d = request.get_json(force=True)
        if not d.get("name"):
            con.close(); return jsonify({"status": "error", "message": "Missing center name"}), 400
        cur.execute("INSERT INTO centers(name,lat,lng) VALUES(?,?,?)",
                    (d.get("name"), float(d["lat"]), float(d["lng"])))
        con.commit(); cid = cur.lastrowid
        cur.execute("SELECT * FROM centers WHERE id=?", (cid,))
        row = dict(cur.fetchone())
        con.close()
        publish("center_created", row)
        return jsonify(row), 201
    cur.execute("SELECT * FROM centers")
    rows = [dict(r) for r in cur.fetchall()]
    con.close()
    return jsonify(rows)

@app.route("/api/vehicles", methods=["GET","POST"])
def vehicles():
    con = db(); cur = con.cursor()
    if request.method == "POST":
        if WRITE_KEY: require_write_key()
        d = request.get_json(force=True)
        if not d.get("name") or d.get("capacity") is None:
            con.close(); return jsonify({"status": "error", "message": "Missing vehicle fields"}), 400
        cur.execute("INSERT INTO vehicles(name,capacity,lat,lng,available) VALUES(?,?,?,?,?)",
                    (d.get("name"), int(d.get("capacity",0)), float(d["lat"]), float(d["lng"]), int(d.get("available",1))))
        con.commit(); vid = cur.lastrowid
        cur.execute("SELECT * FROM vehicles WHERE id=?", (vid,))
        row = dict(cur.fetchone())
        con.close()
        publish("vehicle_created", row)
        return jsonify(row), 201
    cur.execute("SELECT * FROM vehicles")
    rows = [dict(r) for r in cur.fetchall()]
    con.close()
    return jsonify(rows)

@app.route("/api/drop_place/<string:kind>/<int:place_id>", methods=["DELETE"])
def drop_place(kind: str, place_id: int):
    if WRITE_KEY: require_write_key()
    con = db(); cur = con.cursor()
    kind = kind.lower()
    table = None
    if kind == "resource":
        table = "resources"
    elif kind == "need":
        table = "needs"
    elif kind == "vehicle":
        table = "vehicles"
    elif kind == "center":
        table = "centers"
    elif kind == "marker":
        table = "markers"
    else:
        con.close()
        return jsonify({"status": "error", "message": "invalid kind"}), 400

    cur.execute(f"DELETE FROM {table} WHERE id = ?", (place_id,))
    affected = cur.rowcount
    con.commit()
    con.close()
    if affected > 0:
        publish("place_deleted", {"kind": kind, "id": place_id})
        return jsonify({"status": "ok", "dropped_id": place_id, "kind": kind})
    else:
        return jsonify({"status": "not_found", "id": place_id, "kind": kind}), 404

# ...existing code...

# ---------- New: Full Allocation Endpoint ----------    #
# ...existing code...

@app.route("/api/allocate", methods=["POST"])
def allocate():
    if WRITE_KEY: require_write_key()
    params = request.get_json(silent=True) or {}
    max_km = float(params.get("max_km", 200))
    avg_kmph = float(params.get("avg_kmph", 25))

    con = db(); cur = con.cursor()
    cur.execute("SELECT * FROM needs")
    needs_rows = cur.fetchall()
    scored = sorted(needs_rows, key=compute_need_score, reverse=True)

    cur.execute("SELECT * FROM resources WHERE quantity > 0")
    res_rows = cur.fetchall()
    cur.execute("SELECT * FROM vehicles WHERE available=1")
    veh_rows = cur.fetchall()
    cur.execute("SELECT * FROM centers")
    center_rows = cur.fetchall()

    by_type: Dict[str, List[sqlite3.Row]] = {}
    for r in res_rows:
        by_type.setdefault(r["rtype"], []).append(r)

    created: List[Dict[str, Any]] = []

    def nearest(items, lat, lng, key_lat="lat", key_lng="lng"):
        best = None; best_d = 1e9
        for it in items:
            d = distance_km((lat, lng), (it[key_lat], it[key_lng]))
            if d < best_d:
                best, best_d = it, d
        return (best, best_d) if best is not None else (None, None)

    for need in scored:
        lat, lng = need["lat"], need["lng"]
        required: List[Tuple[str,int]] = []
        ppl = max(1, int(need["people"]))
        if need["need_food"]:
            required.append(("food", int(math.ceil(1.5 * ppl))))
        if need["need_water"]:
            required.append(("water", int(math.ceil(2.5 * ppl))))
        if need["need_medical"]:
            required.append(("medical", int(math.ceil(0.2 * ppl))))

        # Find nearest center
        center, center_dist = nearest(center_rows, lat, lng) if center_rows else (None, None)
        # Find nearest vehicle
        vehicle, vehicle_dist = nearest(veh_rows, lat, lng) if veh_rows else (None, None)

        for rtype, req_qty in required:
            found = nearest(by_type.get(rtype, []), lat, lng) if by_type.get(rtype) else (None, None)
            r, dist = found
            if not r or dist > max_km:
                continue
            alloc_qty = min(req_qty, int(r["quantity"]))
            if alloc_qty <= 0:
                continue

            # Mark vehicle as busy
            if vehicle:
                cur.execute("UPDATE vehicles SET available=0 WHERE id=?", (vehicle["id"],))

            eta = eta_minutes(dist, avg_kmph)
            cur.execute(
                "INSERT INTO allocations(need_id,resource_id,rtype,qty_alloc,distance_km,eta_minutes,created_at) VALUES(?,?,?,?,?,?,?)",
                (need["id"], r["id"], rtype, alloc_qty, round(dist,2), eta, datetime.utcnow().isoformat())
            )
            cur.execute("UPDATE resources SET quantity = quantity - ?, updated_at=? WHERE id=?",
                        (alloc_qty, datetime.utcnow().isoformat(), r["id"]))
            created.append({
                "need_id": need["id"],
                "resource_id": r["id"],
                "rtype": rtype,
                "qty": alloc_qty,
                "distance_km": round(dist,2),
                "eta_minutes": eta,
                "vehicle": dict(vehicle) if vehicle else None,
                "center": dict(center) if center else None
            })

    con.commit(); con.close()
    publish("allocations_created", {"count": len(created)})
    return jsonify({"created": created, "count": len(created)})

# ...existing code...

# ---------- Marker endpoints (persistent markers + attachments + history) ----------
@app.route("/api/markers", methods=["GET","POST"])
def markers():
    con = db(); cur = con.cursor()
    if request.method == "POST":
        if WRITE_KEY: require_write_key()
        # supports multipart/form-data (file) or JSON body
        if request.content_type and request.content_type.startswith("multipart/form-data"):
            title = request.form.get("title", "")
            kind = request.form.get("kind", "custom")
            lat = float(request.form["lat"])
            lng = float(request.form["lng"])
            props = request.form.get("props") or "{}"
            try:
                props = json.dumps(json.loads(props))
            except Exception:
                props = json.dumps({"note": props})
            attachment = None
            if "attachment" in request.files:
                f = request.files["attachment"]
                if f.filename:
                    fname = secure_filename(f.filename)
                    ts = datetime.utcnow().strftime("%Y%m%d%H%M%S")
                    fn = f"{ts}_{fname}"
                    path = Path(UPLOAD_DIR) / fn
                    f.save(path)
                    attachment = fn
        else:
            d = request.get_json(force=True)
            if d is None:
                con.close(); return jsonify({"status":"error","message":"Invalid JSON"}), 400
            title = d.get("title", "")
            kind = d.get("kind", "custom")
            lat = float(d["lat"])
            lng = float(d["lng"])
            props = json.dumps(d.get("props") or {})
            attachment = d.get("attachment")
        now = datetime.utcnow().isoformat()
        cur.execute(
            "INSERT INTO markers(title,kind,lat,lng,props,attachment,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)",
            (title, kind, lat, lng, props, attachment, now, now)
        )
        con.commit()
        mid = cur.lastrowid
        cur.execute("SELECT * FROM markers WHERE id=?", (mid,))
        row = dict(cur.fetchone())
        try:
            row["props"] = json.loads(row.get("props") or "{}")
        except Exception:
            row["props"] = {}
        log_marker_history(con, mid, "created", row)
        con.close()
        publish("marker_created", row)
        return jsonify(row), 201

    cur.execute("SELECT * FROM markers ORDER BY id DESC LIMIT 2000")
    rows = []
    for r in cur.fetchall():
        rr = dict(r)
        try:
            rr["props"] = json.loads(rr.get("props") or "{}")
        except Exception:
            rr["props"] = {}
        rows.append(rr)
    con.close()
    return jsonify(rows)

@app.route("/api/markers/<int:mid>", methods=["PUT","DELETE"])
def marker_modify(mid:int):
    con = db(); cur = con.cursor()
    if request.method == "DELETE":
        if WRITE_KEY: require_write_key()
        cur.execute("DELETE FROM markers WHERE id = ?", (mid,))
        affected = cur.rowcount
        con.commit()
        if affected:
            log_marker_history(con, mid, "deleted", {"id": mid})
            publish("marker_deleted", {"id": mid})
            con.close()
            return jsonify({"status": "ok", "deleted_id": mid})
        con.close(); return jsonify({"status":"not_found"}), 404

    # PUT
    if WRITE_KEY: require_write_key()
    if request.content_type and request.content_type.startswith("multipart/form-data"):
        # allow updating attachment via form
        updates = {}
        if "title" in request.form: updates["title"] = request.form.get("title")
        if "kind" in request.form: updates["kind"] = request.form.get("kind")
        if "lat" in request.form: updates["lat"] = float(request.form.get("lat"))
        if "lng" in request.form: updates["lng"] = float(request.form.get("lng"))
        if "props" in request.form:
            try: updates["props"] = json.dumps(json.loads(request.form.get("props")))
            except: updates["props"] = json.dumps({"note": request.form.get("props")})
        if "attachment" in request.files:
            f = request.files["attachment"]
            if f.filename:
                fname = secure_filename(f.filename)
                ts = datetime.utcnow().strftime("%Y%m%d%H%M%S")
                fn = f"{ts}_{fname}"
                path = Path(UPLOAD_DIR) / fn
                f.save(path)
                updates["attachment"] = fn
    else:
        d = request.get_json(force=True)
        if d is None:
            con.close(); return jsonify({"status":"error","message":"Invalid JSON"}), 400
        updates = {}
        for k in ("title","kind","lat","lng","props","attachment"):
            if k in d:
                updates[k] = json.dumps(d[k]) if k=="props" and not isinstance(d[k], str) else d[k]
    if not updates:
        con.close(); return jsonify({"status":"error","message":"No fields to update"}), 400
    updates["updated_at"] = datetime.utcnow().isoformat()
    params = list(updates.values()); params.append(mid)
    set_clause = ", ".join([f"{k} = ?" for k in updates.keys()])
    cur.execute(f"UPDATE markers SET {set_clause} WHERE id = ?", params)
    con.commit()
    cur.execute("SELECT * FROM markers WHERE id=?", (mid,))
    row = dict(cur.fetchone())
    try:
        row["props"] = json.loads(row.get("props") or "{}")
    except Exception:
        row["props"] = {}
    log_marker_history(con, mid, "updated", row)
    con.close()
    publish("marker_updated", row)
    return jsonify(row)

# GeoJSON export & import
@app.route("/api/markers/export", methods=["GET"])
def export_markers():
    con = db(); cur = con.cursor()
    cur.execute("SELECT * FROM markers")
    feats = []
    for r in cur.fetchall():
        props = {}
        try:
            props = json.loads(r["props"] or "{}")
        except:
            props = {"props_raw": r["props"]}
        props.update({"id": r["id"], "title": r["title"], "kind": r["kind"], "attachment": r["attachment"], "created_at": r["created_at"]})
        feats.append({
            "type":"Feature",
            "geometry": {"type":"Point", "coordinates":[r["lng"], r["lat"]]},
            "properties": props
        })
    con.close()
    gj = {"type":"FeatureCollection", "features": feats}
    return jsonify(gj)

@app.route("/api/markers/import", methods=["POST"])
def import_markers():
    if WRITE_KEY: require_write_key()
    # Accept GeoJSON file upload (multipart) or JSON body
    if request.content_type and request.content_type.startswith("multipart/form-data"):
        f = request.files.get("file")
        if not f: abort(400, "file required")
        data = json.load(f)
    else:
        data = request.get_json(force=True)
        if not data: abort(400, "invalid body")
    if data.get("type") != "FeatureCollection":
        abort(400, "geojson FeatureCollection required")
    con = db(); cur = con.cursor()
    created = 0
    for feat in data.get("features", []):
        geom = feat.get("geometry") or {}
        if geom.get("type") != "Point": continue
        coords = geom.get("coordinates", [])
        if len(coords) < 2: continue
        lng, lat = coords[0], coords[1]
        props = feat.get("properties") or {}
        title = props.get("title") or props.get("name") or props.get("id") or ""
        kind = props.get("kind", "custom")
        now = datetime.utcnow().isoformat()
        cur.execute("INSERT INTO markers(title,kind,lat,lng,props,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                    (title, kind, lat, lng, json.dumps(props), now, now))
        con.commit()
        mid = cur.lastrowid
        log_marker_history(con, mid, "imported", {"props": props})
        created += 1
    con.close()
    publish("markers_imported", {"count": created})
    return jsonify({"imported": created})

# marker history read (admin)
@app.route("/api/markers/<int:mid>/history", methods=["GET"])
def marker_history(mid:int):
    con = db(); cur = con.cursor()
    cur.execute("SELECT * FROM marker_history WHERE marker_id=? ORDER BY id DESC LIMIT 200", (mid,))
    hist = [dict(r) for r in cur.fetchall()]
    con.close()
    return jsonify(hist)

# ---------- Inline UI (Index) ----------
INDEX_HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>AI Disaster Relief — Improved</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>
<link rel="stylesheet" href="https://unpkg.com/leaflet.markercluster@1.5.3/dist/MarkerCluster.css"/>
<link rel="stylesheet" href="https://unpkg.com/leaflet.markercluster@1.5.3/dist/MarkerCluster.Default.css"/>
<style>
  html,body { height:100%; margin:0; font-family:system-ui, -apple-system, Segoe UI, Roboto, Arial; }
  header { padding:10px 14px; background:#0b3d91; color:#fff; display:flex; justify-content:space-between; align-items:center; }
  header h1 { font-size:18px; margin:0; }
  .container { display:grid; grid-template-columns: 360px 1fr; height: calc(100% - 50px); }
  aside { padding:12px; border-right: 1px solid #ddd; overflow:auto; background:#fbfbff; }
  #map { width:100%; height:100%; }
  .card { border:1px solid #e5e7eb; border-radius:12px; padding:10px; margin-bottom:12px; background:white; }
  .row { display:flex; gap:8px; flex-wrap:wrap; align-items:center;}
  input, select, button, textarea { padding:8px; border:1px solid #cbd5e1; border-radius:8px; }
  button { background:#0b3d91; color:white; cursor:pointer; border:none; }
  .small-btn { padding:6px 8px; font-size:13px; border-radius:8px; background:#ef4444; color:white; border:none; cursor:pointer; }
  .safe { background:#0b3d91; }
  #place-list { list-style:none; padding:0; margin:6px 0; max-height:260px; overflow:auto; }
  #place-list li { padding:6px 8px; border-bottom:1px solid #f0f0f0; display:flex; justify-content:space-between; align-items:center; gap:8px;}
  .muted { color:#6b7280; }
  .toast { position: fixed; right:16px; bottom:16px; background:#111827; color:white; padding:10px 12px; border-radius:12px; box-shadow:0 8px 30px rgba(0,0,0,.2); display:none; z-index:9999; }
  .controls { display:flex; gap:8px; align-items:center; }
  .legend { background:white; padding:6px 10px; border-radius:8px; box-shadow:0 1px 4px rgba(0,0,0,.2); }
  @media (max-width: 900px) {
    .container { grid-template-columns: 1fr; }
    aside { height: 50vh; }
    #map { height: 50vh; }
  }
</style>
</head>
<body>
<header>
  <h1>AI Disaster Relief — Improved</h1>
  <div class="controls">
    <input id="searchBox" placeholder="Search location (press Enter)"/>
    <button id="geoBtn">My location</button>
    <button id="exportBtn" class="ghost">Export GeoJSON</button>
    <label style="background:#fff;padding:6px;border-radius:8px;color:#111;"><input id="importFile" type="file" style="display:none"/> <span id="importLabel">Import GeoJSON</span></label>
    <button id="refreshBtn" class="ghost">Refresh</button>
  </div>
</header>
<div class="container">
  <aside>
    <div class="card">
      <div style="display:flex;gap:8px;align-items:center;">
        <div><b>Filters</b></div>
        <div style="margin-left:auto">
          <label><input type="checkbox" id="f_resources" checked/> Resources</label>
          <label><input type="checkbox" id="f_needs" checked/> Needs</label>
          <label><input type="checkbox" id="f_centers" checked/> Centers</label>
          <label><input type="checkbox" id="f_vehicles" checked/> Vehicles</label>
        </div>
      </div>
    </div>

    <div class="card">
      <h3 style="margin:6px 0;">Quick Add</h3>
      <div class="row">
        <select id="quick_type">
          <option value="resource">Resource</option>
          <option value="need">Need</option>
          <option value="vehicle">Vehicle</option>
          <option value="center">Center</option>
        </select>
        <input id="quick_name" placeholder="Name/location"/>
        <input id="quick_lat" placeholder="lat" style="width:110px"/>
        <input id="quick_lng" placeholder="lng" style="width:110px"/>
      </div>
      <div class="row" style="margin-top:8px">
        <button id="quickAddBtn" class="safe">Add</button>
        <button id="allocBtn">Allocate</button>
      </div>
    </div>

    <div class="card">
      <h3 style="margin:6px 0;">Places</h3>
      <div class="muted" style="margin-bottom:6px;">Click a row to focus. Use delete to remove.</div>
      <ul id="place-list"></ul>
    </div>

    <div class="card">
      <h3 style="margin:6px 0;">Legend</h3>
      <div class="legend">
        <div>🔵 Resource &nbsp; 🔴 Need &nbsp; 🟢 Center &nbsp; 🟠 Vehicle</div>
      </div>
    </div>

  </aside>

  <div id="map"></div>
</div>

<div id="toast" class="toast"></div>

<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script src="https://unpkg.com/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js"></script>
<script src="https://unpkg.com/leaflet.heat/dist/leaflet-heat.js"></script>

<script>
  // Basic helpers
  function toast(msg){ const el=document.getElementById('toast'); el.textContent=msg; el.style.display='block'; setTimeout(()=>el.style.display='none',2400); }
  async function jget(url){ const r=await fetch(url); if(!r.ok) throw new Error(await r.text()); return r.json(); }
  async function jpost(url, body){ const r=await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body||{})}); if(!r.ok) throw new Error(await r.text()); return r.json(); }
  async function jpostForm(url, form){ const r=await fetch(url, {method:'POST', body: form}); if(!r.ok) throw new Error(await r.text()); return r.json(); }
  async function jdel(url){ const r=await fetch(url, {method:'DELETE'}); return r.json(); }

  const map = L.map('map').setView([13.067, 80.27], 11);
  L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', { maxZoom: 19 }).addTo(map);

  // icons
  const mkBlue = new L.Icon({iconUrl:'https://cdn.jsdelivr.net/gh/pointhi/leaflet-color-markers/img/marker-icon-blue.png', shadowUrl:'https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png', iconSize:[25,41], iconAnchor:[12,41]});
  const mkRed  = new L.Icon({iconUrl:'https://cdn.jsdelivr.net/gh/pointhi/leaflet-color-markers/img/marker-icon-red.png',  shadowUrl:'https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png', iconSize:[25,41], iconAnchor:[12,41]});
  const mkGreen= new L.Icon({iconUrl:'https://cdn.jsdelivr.net/gh/pointhi/leaflet-color-markers/img/marker-icon-green.png',shadowUrl:'https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png', iconSize:[25,41], iconAnchor:[12,41]});
  const mkOrange=new L.Icon({iconUrl:'https://cdn.jsdelivr.net/gh/pointhi/leaflet-color-markers/img/marker-icon-orange.png',shadowUrl:'https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png', iconSize:[25,41], iconAnchor:[12,41]});
  const icons = { resource: mkBlue, need: mkRed, center: mkGreen, vehicle: mkOrange, custom: mkBlue };

  // layers + clustering
  const clusters = {
    resources: L.markerClusterGroup(),
    needs: L.markerClusterGroup(),
    centers: L.markerClusterGroup(),
    vehicles: L.markerClusterGroup()
  };
  const allocLayer = L.layerGroup();
  Object.values(clusters).forEach(c=>map.addLayer(c));
  map.addLayer(allocLayer);

  let state = { resources:[], needs:[], centers:[], vehicles:[], allocations:[], markers:[] };

  function clearClusters(){
    Object.values(clusters).forEach(c=>{ c.clearLayers(); });
    allocLayer.clearLayers();
  }

  function renderMap(){
    clearClusters();
    // resources
    state.resources.forEach(r=>{
      if(!document.getElementById('f_resources').checked) return;
      const m = L.marker([r.lat,r.lng], {icon: icons.resource})
        .bindPopup(`<b>${r.name}</b><br/>${r.rtype} • qty: ${r.quantity}<br/><span class="muted">id ${r.id}</span>`);
      clusters.resources.addLayer(m);
    });
    // needs
    state.needs.forEach(n=>{
      if(!document.getElementById('f_needs').checked) return;
      const reqs = [];
      if(n.need_food) reqs.push("food");
      if(n.need_water) reqs.push("water");
      if(n.need_medical) reqs.push("medical");
      const m = L.marker([n.lat,n.lng], {icon: icons.need})
        .bindPopup(`<b>${n.location_name}</b><br/>people: ${n.people} • sev: ${n.severity}<br/>needs: ${reqs.join(", ")||"—"}${n.blocked ? '<br/><span style="color:#dc2626">blocked</span>':''}<br/><span class="muted">id ${n.id}</span>`);
      clusters.needs.addLayer(m);
    });
    // centers
    state.centers.forEach(c=>{
      if(!document.getElementById('f_centers').checked) return;
      const m = L.marker([c.lat,c.lng], {icon: icons.center})
        .bindPopup(`<b>Center</b><br/>${c.name}<br/><span class="muted">id ${c.id}</span>`);
      clusters.centers.addLayer(m);
    });
    // vehicles
    state.vehicles.forEach(v=>{
      if(!document.getElementById('f_vehicles').checked) return;
      const m = L.marker([v.lat,v.lng], {icon: icons.vehicle})
        .bindPopup(`<b>${v.name}</b><br/>cap: ${v.capacity} • ${v.available? 'available':'busy'}`);
      clusters.vehicles.addLayer(m);
    });
    // allocations as lines
    state.allocations.slice(0,100).forEach(a=>{
      const need = state.needs.find(n=>n.id===a.need_id);
      const res = state.resources.find(r=>r.id===a.resource_id);
      if(!need||!res) return;
      const line = L.polyline([[need.lat,need.lng],[res.lat,res.lng]], {weight:3, opacity:0.6});
      line.addTo(allocLayer).bindPopup(`<b>${a.rtype.toUpperCase()}</b>: ${a.qty_alloc || a.qty} units<br/>${a.distance_km} km • ETA ${a.eta_minutes}m`);
    });

    // heatmap (needs density)
    const heatPts = state.needs.map(n=>[n.lat, n.lng, Math.min(1, Math.max(0.2, n.severity/5))]);
    if(window.heatLayer) map.removeLayer(window.heatLayer);
    window.heatLayer = L.heatLayer(heatPts, {radius: 25, blur:15, maxZoom: 12});
    // don't add heat by default; user can toggle later (for now keep hidden)
  }

  function renderList(){
    const ul = document.getElementById('place-list'); ul.innerHTML='';
    const append = (kind, obj, title, sub) => {
      const li = document.createElement('li');
      const left = document.createElement('div');
      left.style.cursor='pointer';
      left.innerHTML = `<div><b>${title}</b></div><div class="muted">${sub}</div>`;
      left.onclick = ()=> map.setView([obj.lat, obj.lng], 14);
      const right = document.createElement('div');
      const del = document.createElement('button'); del.className='small-btn'; del.textContent='Delete';
      del.onclick = async (ev)=>{
        ev.stopPropagation();
        try{
          const res = await jdel(`/api/drop_place/${kind}/${obj.id}`);
          toast(res.status==='ok'?`Deleted ${kind} ${obj.id}`:'Not found');
          loadAll();
        }catch(e){ toast('Delete failed'); }
      };
      right.appendChild(del);
      li.appendChild(left); li.appendChild(right);
      ul.appendChild(li);
    };
    state.resources.forEach(r=> append('resource', r, `${r.name} (${r.rtype})`, `qty ${r.quantity}`));
    state.needs.forEach(n=> append('need', n, `${n.location_name}`, `people ${n.people} • sev ${n.severity}`));
    state.centers.forEach(c=> append('center', c, `Center: ${c.name}`, `id ${c.id}`));
    state.vehicles.forEach(v=> append('vehicle', v, `Vehicle: ${v.name}`, `cap ${v.capacity}`));
  }

  async function loadAll(){
    try{
      const [resources, needs, centers, vehicles, allocations, markers] = await Promise.all([
        jget('/api/resources'), jget('/api/needs'), jget('/api/centers'), jget('/api/vehicles'), jget('/api/allocations'), jget('/api/markers')
      ]);
      state = { resources, needs, centers, vehicles, allocations, markers };
      renderMap(); renderList();
      // trigger browser notification for new needs (simple logic)
      if(window.Notification && Notification.permission === 'granted'){
        const lastCheck = window.lastNeedCheck || 0;
        const now = Date.now();
        const newNeeds = needs.filter(n=> Date.parse(n.created_at) > lastCheck);
        newNeeds.slice(0,3).forEach(n=>{
          new Notification('New need reported', { body: `${n.location_name} — ${n.people} people` });
        });
        window.lastNeedCheck = now;
      }
    }catch(e){
      console.error(e); toast('Failed to load data');
    }
  }

  // initial load
  loadAll();

  // SSE
  try{
    const es = new EventSource('/events');
    es.onmessage = (e)=>{
      const evt = JSON.parse(e.data);
      if(evt.type==='hello') return;
      // refresh for certain events
      if(evt.type.endsWith('_created') || evt.type.endsWith('_updated') || evt.type==='place_deleted' || evt.type==='allocations_created' || evt.type==='markers_imported'){
        loadAll();
      }
    };
    es.addEventListener('ping', ()=>{});
  }catch(e){ console.warn('SSE failed', e); }

  // filters
  ['f_resources','f_needs','f_centers','f_vehicles'].forEach(id=>{
    document.getElementById(id).onchange = ()=> renderMap();
  });

  // quick add
  document.getElementById('quickAddBtn').onclick = async ()=>{
    const t = document.getElementById('quick_type').value;
    const name = document.getElementById('quick_name').value || (t==='need'?'Unnamed':'Unnamed');
    const lat = parseFloat(document.getElementById('quick_lat').value);
    const lng = parseFloat(document.getElementById('quick_lng').value);
    if(Number.isNaN(lat) || Number.isNaN(lng)){ toast('Enter lat/lng'); return; }
    try{
      if(t==='resource'){
        await jpost('/api/resources', { name, rtype:'food', quantity:100, lat, lng });
        toast('Resource added');
      }else if(t==='need'){
        await jpost('/api/needs', { location_name: name, people: 100, severity:3, need_food:1, need_water:1, need_medical:0, lat, lng, blocked:0 });
        toast('Need reported');
      }else if(t==='vehicle'){
        await jpost('/api/vehicles', { name, capacity:500, lat, lng, available:1 });
        toast('Vehicle added');
      }else if(t==='center'){
        await jpost('/api/centers', { name, lat, lng });
        toast('Center added');
      }
      loadAll();
    }catch(e){ console.error(e); toast('Add failed'); }
  };

  document.getElementById('allocBtn').onclick = async ()=>{
    try{
      const res = await jpost('/api/allocate', { max_km:200, avg_kmph:25 });
      toast(`Allocations created: ${res.count}`);
      loadAll();
    }catch(e){ toast('Allocation failed'); }
  };

  // map click -> add (popup)
  map.on('click', function(e){
    const lat = e.latlng.lat.toFixed(6), lng = e.latlng.lng.toFixed(6);
    const html = `<div style="min-width:300px">
      <label>Type: <select id="add_type"><option value="resource">Resource</option><option value="need">Need</option><option value="vehicle">Vehicle</option><option value="center">Center</option></select></label>
      <div id="add_fields" style="margin-top:6px"></div>
      <div style="margin-top:8px"><button id="add_save" class="safe">Save</button> <button id="add_cancel">Cancel</button></div>
      <div class="muted" style="margin-top:6px">Clicked: ${lat}, ${lng}</div>
    </div>`;
    const pop = L.popup({maxWidth:420}).setLatLng(e.latlng).setContent(html).openOn(map);
    setTimeout(()=>{
      const fields = document.getElementById('add_fields');
      function renderFields(type){
        if(type==='resource'){
          fields.innerHTML = `<div><input id="ar_name" placeholder="Name"/><input id="ar_qty" type="number" value="100" style="width:90px"/></div>
            <div style="margin-top:6px">Lat: <input id="ar_lat" value="${lat}" readonly style="width:110px"/> Lng: <input id="ar_lng" value="${lng}" readonly style="width:110px"/></div>`;
        }else if(type==='need'){
          fields.innerHTML = `<div><input id="an_loc" placeholder="Location name"/><input id="an_people" type="number" value="100" style="width:90px"/></div>
            <div style="margin-top:6px">Lat: <input id="an_lat" value="${lat}" readonly style="width:110px"/> Lng: <input id="an_lng" value="${lng}" readonly style="width:110px"/></div>`;
        }else if(type==='vehicle'){
          fields.innerHTML = `<div><input id="av_name" placeholder="Vehicle name"/><input id="av_cap" type="number" value="500" style="width:90px"/></div>
            <div style="margin-top:6px">Lat: <input id="av_lat" value="${lat}" readonly style="width:110px"/> Lng: <input id="av_lng" value="${lng}" readonly style="width:110px"/></div>`;
        }else{
          fields.innerHTML = `<div><input id="ac_name" placeholder="Center name"/></div><div style="margin-top:6px">Lat: <input id="ac_lat" value="${lat}" readonly style="width:110px"/> Lng: <input id="ac_lng" value="${lng}" readonly style="width:110px"/></div>`;
        }
      }
      const typeSel = document.getElementById('add_type');
      renderFields(typeSel.value);
      typeSel.onchange = ()=> renderFields(typeSel.value);
      document.getElementById('add_cancel').onclick = ()=> map.closePopup();
      document.getElementById('add_save').onclick = async ()=>{
        const t = typeSel.value;
        try{
          if(t==='resource'){
            await jpost('/api/resources', { name: document.getElementById('ar_name').value||'Unnamed', rtype:'food', quantity: parseInt(document.getElementById('ar_qty').value||'0'), lat: parseFloat(document.getElementById('ar_lat').value), lng: parseFloat(document.getElementById('ar_lng').value) });
            toast('Resource added');
          }else if(t==='need'){
            await jpost('/api/needs', { location_name: document.getElementById('an_loc').value||'Unnamed', people: parseInt(document.getElementById('an_people').value||'0'), severity:3, need_food:1, need_water:1, need_medical:0, lat: parseFloat(document.getElementById('an_lat').value), lng: parseFloat(document.getElementById('an_lng').value), blocked:0 });
            toast('Need reported');
          }else if(t==='vehicle'){
            await jpost('/api/vehicles', { name: document.getElementById('av_name').value||'Vehicle', capacity: parseInt(document.getElementById('av_cap').value||'0'), lat: parseFloat(document.getElementById('av_lat').value), lng: parseFloat(document.getElementById('av_lng').value), available:1 });
            toast('Vehicle added');
          }else{
            await jpost('/api/centers', { name: document.getElementById('ac_name').value||'Center', lat: parseFloat(document.getElementById('ac_lat').value), lng: parseFloat(document.getElementById('ac_lng').value) });
            toast('Center added');
          }
          map.closePopup(); loadAll();
        }catch(err){ console.error(err); toast('Save failed'); }
      };
    },0);
  });

  // geolocation
  document.getElementById('geoBtn').onclick = ()=>{
    if(!navigator.geolocation){ toast('Geolocation not supported'); return; }
    navigator.geolocation.getCurrentPosition(pos=>{
      const lat=pos.coords.latitude, lng=pos.coords.longitude;
      map.setView([lat,lng],14);
      L.marker([lat,lng]).addTo(map).bindPopup('You are here').openPopup();
    }, err=> toast('Geolocation denied'));
  };

  // search via Nominatim (client-side)
  document.getElementById('searchBox').addEventListener('keydown', async (e)=>{
    if(e.key !== 'Enter') return;
    const q = e.target.value.trim();
    if(!q) return;
    try{
      const r = await fetch(`https://nominatim.openstreetmap.org/search?format=json&q=${encodeURIComponent(q)}`);
      const j = await r.json();
      if(j && j.length){
        const s = j[0];
        const lat=parseFloat(s.lat), lon=parseFloat(s.lon);
        map.setView([lat, lon], 14);
        L.marker([lat,lon]).addTo(map).bindPopup(s.display_name).openPopup();
      }else{ toast('No results'); }
    }catch(e){ toast('Search failed'); }
  });

  // export geojson
  document.getElementById('exportBtn').onclick = async ()=>{
    try{
      const data = await jget('/api/markers/export');
      const blob = new Blob([JSON.stringify(data, null, 2)], {type:'application/json'});
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a'); a.href=url; a.download='markers.geojson'; a.click();
      URL.revokeObjectURL(url);
      toast('Exported markers.geojson');
    }catch(e){ toast('Export failed'); }
  };

  // import geojson
  const importFile = document.getElementById('importFile');
  const importLabel = document.getElementById('importLabel');
  importLabel.onclick = ()=> importFile.click();
  importFile.onchange = async (e)=>{
    const f = e.target.files[0];
    if(!f) return;
    const form = new FormData(); form.append('file', f);
    try{
      const res = await jpostForm('/api/markers/import', form);
      toast(`Imported ${res.imported}`);
      loadAll();
    }catch(err){ console.error(err); toast('Import failed'); }
  };

  document.getElementById('refreshBtn').onclick = loadAll;

  // Request permission for notifications
  if(window.Notification && Notification.permission !== 'granted'){
    Notification.requestPermission().then(()=>{});
  }

</script>
</body>
</html>
"""

# ---------- Main ----------
if __name__ == "__main__":
    init_db()
    port = int(os.environ.get("PORT", "5000"))
    print(f"Starting improved tracker on port {port}, DB={DB_PATH}, uploads={UPLOAD_DIR}")
    app.run(host="0.0.0.0", port=port, debug=True, threaded=True)
