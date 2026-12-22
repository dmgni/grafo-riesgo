"""
Acceso a datos. Dos implementaciones con la misma interfaz `consultar(sql, token) -> list[dict]`:

* DatabricksRepo: SQL Warehouse via databricks-sql-connector. Mantiene un pool chico de
  conexiones para el service principal de la app y abre conexiones por usuario cuando se usa
  autorizacion on-behalf-of (GRAFO_AUTH=usuario).
* LocalRepo: DuckDB sobre los parquet generados por scripts/ejecutar_local.py (desarrollo).

El SQL que genera graph_service.py es compatible con ambos motores.
"""
from __future__ import annotations

import datetime as dt
import decimal
import glob
import hashlib
import logging
import math
import os
import queue
import threading
import time

from .config import CFG

log = logging.getLogger("grafo.datos")

TABLAS_APP = ("grafo_nodos", "grafo_adyacencia", "grafo_detalle_eventos", "grafo_meta", "grafo_casos_demo",
              "grafo_patrones", "grafo_patrones_nodos")
import json  # noqa: E402


def _limpiar(v):
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if type(v).__name__ == "ndarray":  # arrays de Databricks SQL llegan como numpy
        return [_limpiar(x) for x in v.tolist()]
    if isinstance(v, (list, tuple)):
        return [_limpiar(x) for x in v]
    if hasattr(v, "item"):  # numpy escalar
        return _limpiar(v.item())
    return v


def _filas(cursor) -> list[dict]:
    cols = [d[0] for d in cursor.description]
    return [{c: _limpiar(v) for c, v in zip(cols, fila)} for fila in cursor.fetchall()]


class LocalRepo:
    def __init__(self, data_dir: str):
        import duckdb
        self.con = duckdb.connect()
        self.lock = threading.Lock()
        base = os.path.abspath(data_dir)
        for t in TABLAS_APP:
            archivos = glob.glob(os.path.join(base, t, "*.parquet"))
            if not archivos:
                raise FileNotFoundError(f"No hay parquet para {t} en {base}. Ejecuta scripts/ejecutar_local.py")
            self.con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{os.path.join(base, t, '*.parquet')}')")
        log.info("LocalRepo listo sobre %s", base)

    def consultar(self, sql: str, token: str | None = None, como_app: bool = False) -> list[dict]:
        with self.lock:
            cur = self.con.cursor()
            cur.execute(sql)
            return _filas(cur)


class DatabricksRepo:
    def __init__(self):
        from databricks.sdk.core import Config as SdkConfig
        if not CFG.warehouse_id:
            raise RuntimeError("Falta DATABRICKS_WAREHOUSE_ID (agrega el SQL warehouse como recurso de la app)")
        self.sdk = SdkConfig()  # toma DATABRICKS_HOST / CLIENT_ID / CLIENT_SECRET inyectados por Apps
        self.http_path = f"/sql/1.0/warehouses/{CFG.warehouse_id}"
        self.pool: queue.LifoQueue = queue.LifoQueue(maxsize=CFG.pool)
        self.usuarios: dict[str, tuple[float, object]] = {}
        self.lock_usuarios = threading.Lock()

    def _host(self):
        return self.sdk.host.replace("https://", "").rstrip("/")

    def _conectar_app(self):
        from databricks import sql
        return sql.connect(server_hostname=self._host(), http_path=self.http_path,
                           credentials_provider=lambda: self.sdk.authenticate)

    def _conectar_usuario(self, token: str):
        from databricks import sql
        return sql.connect(server_hostname=self._host(), http_path=self.http_path, access_token=token)

    def _ejecutar(self, con, sql_txt):
        with con.cursor() as cur:
            cur.execute(sql_txt)
            return _filas(cur)

    def consultar(self, sql_txt: str, token: str | None = None, como_app: bool = False) -> list[dict]:
        if CFG.auth == "usuario" and not como_app:
            if not token:
                raise PermissionError("Autorizacion de usuario activa pero no llego x-forwarded-access-token")
            return self._consultar_usuario(sql_txt, token)
        try:
            con = self.pool.get_nowait()
        except queue.Empty:
            con = self._conectar_app()
        try:
            filas = self._ejecutar(con, sql_txt)
        except Exception:
            try:
                con.close()
            except Exception:
                pass
            con = self._conectar_app()  # un reintento con conexion nueva
            filas = self._ejecutar(con, sql_txt)
        try:
            self.pool.put_nowait(con)
        except queue.Full:
            con.close()
        return filas

    def _consultar_usuario(self, sql_txt, token):
        clave = hashlib.sha256(token.encode()).hexdigest()
        ahora = time.time()
        with self.lock_usuarios:
            for k in [k for k, (t, _) in self.usuarios.items() if ahora - t > 600]:
                try:
                    self.usuarios.pop(k)[1].close()
                except Exception:
                    pass
            par = self.usuarios.get(clave)
        con = par[1] if par else self._conectar_usuario(token)
        try:
            filas = self._ejecutar(con, sql_txt)
        except Exception:
            con = self._conectar_usuario(token)
            filas = self._ejecutar(con, sql_txt)
        with self.lock_usuarios:
            self.usuarios[clave] = (ahora, con)
        return filas


class StatementRepo:
    """SQL Warehouse via la Statement Execution API (databricks-sdk). No necesita conexiones
    abiertas; lo usa el notebook de prueba de carga para medir con el mismo codigo de la app."""

    _TIPOS = {"INT": int, "LONG": int, "BIGINT": int, "SHORT": int, "BYTE": int, "DOUBLE": float, "FLOAT": float,
              "DECIMAL": float, "BOOLEAN": lambda v: v.lower() == "true", "ARRAY": json.loads}

    def __init__(self, warehouse_id: str, cliente=None):
        from databricks.sdk import WorkspaceClient
        self.w = cliente or WorkspaceClient()
        self.wid = warehouse_id

    def consultar(self, sql_txt: str, token: str | None = None, como_app: bool = False) -> list[dict]:
        from databricks.sdk.service.sql import Disposition, Format, StatementState
        r = self.w.statement_execution.execute_statement(statement=sql_txt, warehouse_id=self.wid, wait_timeout="50s",
                                                         disposition=Disposition.INLINE, format=Format.JSON_ARRAY)
        while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(0.3)
            r = self.w.statement_execution.get_statement(r.statement_id)
        if r.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(f"{r.status.state}: {r.status.error.message if r.status.error else ''}")
        cols = [(c.name, str(c.type_name.value if hasattr(c.type_name, "value") else c.type_name).upper())
                for c in r.manifest.schema.columns]
        filas = list((r.result.data_array or []) if r.result else [])
        chunk = r.result.next_chunk_index if r.result else None
        while chunk is not None:
            parte = self.w.statement_execution.get_statement_result_chunk_n(r.statement_id, chunk)
            filas += parte.data_array or []
            chunk = parte.next_chunk_index
        out = []
        for f in filas:
            d = {}
            for (nombre, tipo), v in zip(cols, f):
                conv = self._TIPOS.get(tipo)
                d[nombre] = None if v is None else conv(v) if conv else v
            out.append(d)
        return out


# ---------------------------------------------------------------------------
# Auditoria: quien consulto que. Se escribe en lote (cada pocos segundos) para no agregar
# latencia a la consulta ni generar un commit Delta por cada clic. Siempre con la identidad
# de la app, aunque las consultas de datos usen la identidad del analista.
# ---------------------------------------------------------------------------

class Auditor:
    def __init__(self, cada_seg: float = 15.0):
        self.cola: queue.Queue = queue.Queue()
        self.cada = cada_seg
        threading.Thread(target=self._bucle, daemon=True, name="auditor").start()

    def registrar(self, **reg):
        reg.setdefault("ts", dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
        self.cola.put(reg)

    def _bucle(self):
        while True:
            time.sleep(self.cada)
            self.vaciar()

    def vaciar(self):
        lote = []
        while not self.cola.empty() and len(lote) < 500:
            lote.append(self.cola.get_nowait())
        if not lote:
            return
        try:
            if CFG.backend == "local":
                with open(CFG.audit_file, "a", encoding="utf-8") as fh:
                    for r in lote:
                        fh.write(json.dumps(r, ensure_ascii=False) + "\n")
            else:
                filas = ",\n".join(
                    f"(TIMESTAMP '{r['ts']}', {_lit(r.get('usuario'))}, {_lit(r.get('accion'))}, {_lit(r.get('ids'))}, "
                    f"{_lit(r.get('parametros'))}, {int(r.get('n_nodos') or 0)}, {int(r.get('n_aristas') or 0)}, "
                    f"{int(r.get('ms') or 0)}, {'true' if r.get('ok', True) else 'false'}, {_lit(r.get('error'))})"
                    for r in lote)
                repo().consultar(f"INSERT INTO {CFG.t('grafo_auditoria')} VALUES {filas}", token=None, como_app=True)
        except Exception:  # noqa: BLE001
            log.exception("No se pudo escribir la auditoria; se reintenta en el proximo ciclo")
            for r in lote:
                self.cola.put(r)


def _lit(v) -> str:
    if v is None:
        return "NULL"
    v = str(v)[:4000].replace("\\", "\\\\").replace("'", "\\'")
    return f"'{v}'"


_repo = None
_auditor = None
_lock = threading.Lock()


def repo():
    global _repo
    with _lock:
        if _repo is None:
            _repo = LocalRepo(CFG.data_dir) if CFG.backend == "local" else DatabricksRepo()
    return _repo


def auditor() -> Auditor:
    global _auditor
    with _lock:
        if _auditor is None:
            _auditor = Auditor()
    return _auditor
