"""
Red de Relaciones PLA / Fraude - Databricks App (FastAPI + Cytoscape.js).

Local:      GRAFO_BACKEND=local GRAFO_DATA_DIR=../datos_locales/grafo_pla.db python app.py
Databricks: ver app.yaml (el puerto llega en DATABRICKS_APP_PORT).
"""
import json
import logging
import os
import time
from datetime import date

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from backend import grafo
from backend.config import CFG
from backend.datos import auditor

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("grafo.app")
AQUI = os.path.dirname(os.path.abspath(__file__))

app = FastAPI(title="Red de Relaciones PLA / Fraude", docs_url="/api/docs", openapi_url="/api/openapi.json")


def _token(req: Request):
    return req.headers.get("x-forwarded-access-token")


def _usuario(req: Request):
    return req.headers.get("x-forwarded-email") or req.headers.get("x-forwarded-preferred-username") or "local"


class PedidoRed(BaseModel):
    ids: str = Field(..., description="RUT, lista de RUT o IDs de nodo separados por coma, espacio o salto de linea")
    saltos: int = 2
    desde: date
    hasta: date
    tipos: list[str] | None = None
    expandir_comercios: bool = False
    hub_grado: int | None = None
    max_nodos: int | None = None
    max_vecinos: int | None = None
    monto_min: float = 0
    contexto_ids: list[str] | None = None
    max_comercios: int | None = None


class PedidoEventos(BaseModel):
    src: str
    dst: str
    edge_type: str
    desde: date
    hasta: date


def _manejar(fn, req, accion=None, audit_ids=None, parametros=None, **kw):
    t0 = time.time()
    reg = dict(usuario=_usuario(req), accion=accion, ids=audit_ids,
               parametros=json.dumps(parametros, default=str, ensure_ascii=False) if parametros else None)
    try:
        r = fn(token=_token(req), **kw)
        if accion:
            st = r.get("stats", {}) if isinstance(r, dict) else {}
            auditor().registrar(**reg, n_nodos=st.get("nodos"), n_aristas=st.get("aristas"),
                                ms=int((time.time() - t0) * 1000), ok=True)
        return r
    except ValueError as e:
        _auditar_error(accion, reg, t0, e)
        raise HTTPException(400, str(e))
    except PermissionError as e:
        _auditar_error(accion, reg, t0, e)
        raise HTTPException(403, str(e))
    except Exception as e:  # noqa: BLE001
        log.exception("Error no controlado")
        _auditar_error(accion, reg, t0, e)
        raise HTTPException(500, f"Error consultando datos: {type(e).__name__}: {e}")


def _auditar_error(accion, reg, t0, e):
    if accion:
        auditor().registrar(**reg, ms=int((time.time() - t0) * 1000), ok=False, error=f"{type(e).__name__}: {e}"[:500])


@app.get("/api/meta")
def api_meta(req: Request):
    m = _manejar(grafo.meta, req)
    m["usuario"] = _usuario(req)
    return m


@app.post("/api/red")
def api_red(p: PedidoRed, req: Request):
    params = p.model_dump(exclude={"ids", "contexto_ids"})
    return _manejar(grafo.explorar, req, accion="RED" if not p.contexto_ids else "EXPANDIR", audit_ids=p.ids[:2000],
                    parametros=params,
                    **{"ids": p.ids, "saltos": p.saltos, "desde": str(p.desde), "hasta": str(p.hasta), "tipos": p.tipos,
                       "expandir_comercios": p.expandir_comercios, "hub_grado": p.hub_grado, "max_nodos": p.max_nodos,
                       "max_vecinos": p.max_vecinos, "monto_min": p.monto_min, "contexto_ids": p.contexto_ids,
                       "max_comercios": p.max_comercios})


@app.post("/api/eventos")
def api_eventos(p: PedidoEventos, req: Request):
    return _manejar(grafo.eventos, req, accion="EVENTOS", audit_ids=f"{p.src}>{p.dst}", parametros=p.model_dump(),
                    src=p.src, dst=p.dst, edge_type=p.edge_type, desde=str(p.desde), hasta=str(p.hasta))


@app.get("/api/buscar")
def api_buscar(q: str, req: Request):
    return _manejar(grafo.buscar, req, q=q)


@app.on_event("shutdown")
def _cerrar():
    auditor().vaciar()  # no perder registros pendientes al detener o redesplegar la app


@app.get("/api/salud")
def salud():
    return JSONResponse({"ok": True, "backend": CFG.backend})


app.mount("/static", StaticFiles(directory=os.path.join(AQUI, "static")), name="static")


# Version de los archivos estaticos: cambia en cada despliegue o reinicio, asi el navegador nunca mezcla
# un index.html nuevo con un app.js viejo guardado en cache.
VERSION_ESTATICOS = str(int(time.time()))


@app.middleware("http")
async def sin_cache(request: Request, call_next):
    resp = await call_next(request)
    if request.url.path == "/" or request.url.path.startswith("/static/"):
        resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.get("/")
def index():
    with open(os.path.join(AQUI, "static", "index.html"), encoding="utf-8") as fh:
        html = fh.read()
    for f in ("app.js", "styles.css"):
        html = html.replace(f"/static/{f}", f"/static/{f}?v={VERSION_ESTATICOS}")
    return HTMLResponse(html)


if __name__ == "__main__":
    port = int(os.getenv("DATABRICKS_APP_PORT", os.getenv("PORT", "8000")))
    uvicorn.run(app, host="0.0.0.0", port=port)
