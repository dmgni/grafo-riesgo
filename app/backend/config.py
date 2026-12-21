"""Configuracion de la app por variables de entorno (definidas en app.yaml)."""
import os
from dataclasses import dataclass


def _int(nombre, defecto):
    try:
        return int(os.getenv(nombre, defecto))
    except ValueError:
        return defecto


@dataclass(frozen=True)
class Config:
    backend: str = os.getenv("GRAFO_BACKEND", "databricks")           # databricks | local
    catalogo: str = os.getenv("GRAFO_CATALOGO", "workspace")
    esquema: str = os.getenv("GRAFO_ESQUEMA", "grafo_pla")
    warehouse_id: str = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
    # app: consulta con el service principal de la app.
    # usuario: consulta con el token del analista (on-behalf-of) -> respeta sus permisos UC y deja
    #          trazabilidad por usuario en system.query.history. Recomendado en el banco.
    auth: str = os.getenv("GRAFO_AUTH", "app")
    data_dir: str = os.getenv("GRAFO_DATA_DIR", "../datos_locales/grafo_pla.db")
    max_saltos: int = _int("GRAFO_MAX_SALTOS", 4)
    max_nodos: int = _int("GRAFO_MAX_NODOS", 400)
    max_nodos_tope: int = _int("GRAFO_MAX_NODOS_TOPE", 1500)
    max_vecinos: int = _int("GRAFO_MAX_VECINOS", 40)
    hub_grado: int = _int("GRAFO_HUB_GRADO", 150)
    max_comercios: int = _int("GRAFO_MAX_COMERCIOS", 5)  # comercios por nodo (los mas relevantes por monto)
    max_eventos: int = _int("GRAFO_MAX_EVENTOS", 500)
    pool: int = _int("GRAFO_POOL_CONEXIONES", 4)
    audit_file: str = os.getenv("GRAFO_AUDIT_FILE", "auditoria_local.jsonl")  # solo backend local

    def t(self, nombre: str) -> str:
        if self.backend == "local":
            return nombre
        return f"`{self.catalogo}`.`{self.esquema}`.`{nombre}`"


CFG = Config()
