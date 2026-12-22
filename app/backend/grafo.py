"""
Servicio de exploracion del multigrafo.

Expansion por saltos (BFS) contra grafo_adyacencia: una consulta SQL por salto, filtrada por
periodo y tipos de relacion, agregada por (nodo, vecino, tipo) y limitada a los `max_vecinos`
vecinos mas relevantes de cada nodo (las relaciones estructurales siempre primero, luego por
monto). Los "hubs" (comercios o nodos con grado muy alto) se muestran pero no se expanden, para
que una consulta de 3-4 saltos no explote. Al final se traen las aristas entre los nodos del
ultimo salto para que se vean anillos y ciclos.

El resultado se arma como un networkx.MultiDiGraph (un par de nodos puede tener varias
aristas de distinto tipo) y se calculan metricas locales antes de serializarlo a Cytoscape.
"""
from __future__ import annotations

import json
import re
import time
from collections import defaultdict
from datetime import date, timedelta

import networkx as nx

from .config import CFG
from .datos import repo

TIPOS = ["TRANSFERENCIA", "COMPRA_TC", "COMPRA_TD", "SOCIETARIA", "FAMILIAR", "DISPOSITIVO"]
ESTRUCTURALES = ("SOCIETARIA", "FAMILIAR")
_ID_OK = re.compile(r"^[A-Z0-9][A-Z0-9_\-.:]{0,63}$")
_RUT = re.compile(r"^(\d{1,3}(?:\.?\d{3}){1,2})-?([\dK])$")


# ---------------------------------------------------------------------------
# Validacion / normalizacion (todo valor que va al SQL pasa por aqui)
# ---------------------------------------------------------------------------

def normalizar_ids(texto: str | list[str]) -> list[str]:
    """Acepta RUT con o sin puntos/guion (12.345.678-9, 123456789) o IDs de nodo (DEV-000123)."""
    tokens = texto if isinstance(texto, list) else re.split(r"[\s,;]+", texto or "")
    out = []
    for tok in tokens:
        tok = tok.strip().upper()
        if not tok:
            continue
        m = _RUT.match(tok)
        if m:
            tok = f"{m.group(1).replace('.', '')}-{m.group(2)}"
        if not _ID_OK.match(tok):
            raise ValueError(f"Identificador no valido: {tok!r}")
        if tok not in out:
            out.append(tok)
    return out


def _lista_sql(ids) -> str:
    for i in ids:
        if not _ID_OK.match(i):
            raise ValueError(f"Identificador no valido: {i!r}")
    return ", ".join(f"'{i}'" for i in ids)


def _fecha(s: str) -> str:
    return date.fromisoformat(s).isoformat()


def _tipos(tipos) -> list[str]:
    t = [x for x in (tipos or TIPOS) if x in TIPOS]
    if not t:
        raise ValueError("Debe seleccionar al menos un tipo de relacion")
    return t


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

def _sql_vecindario(nodos, desde, hasta, tipos, monto_min, max_vecinos, solo_vecinos=None, max_comercios=5) -> str:
    filtro_vec = f"AND nbr_id IN ({_lista_sql(solo_vecinos)})" if solo_vecinos else ""
    transaccionales = ", ".join(f"'{t}'" for t in tipos if t not in ESTRUCTURALES) or "''"
    return f"""
WITH base AS (
  SELECT node_id, nbr_id, src_id, dst_id, edge_type, subtipo, dirigida, nbr_type, nbr_grado,
         SUM(n_ops) AS n_ops, SUM(monto_total) AS monto_total, MAX(monto_max) AS monto_max,
         MIN(fecha_desde) AS fecha_desde, MAX(fecha_hasta) AS fecha_hasta, MAX(attrs) AS attrs
  FROM {CFG.t('grafo_adyacencia')}
  WHERE node_id IN ({_lista_sql(nodos)})
    AND edge_type IN ({', '.join(f"'{t}'" for t in tipos)})
    AND ({_filtro_periodo(desde, hasta)})
    {filtro_vec}
  GROUP BY node_id, nbr_id, src_id, dst_id, edge_type, subtipo, dirigida, nbr_type, nbr_grado
),
basef AS (
  SELECT * FROM base
  WHERE edge_type NOT IN ({transaccionales}) OR monto_total IS NULL OR monto_total >= {float(monto_min)}
),
vec AS (
  SELECT node_id, nbr_id, CASE WHEN MAX(nbr_type) = 'COMERCIO' THEN 1 ELSE 0 END AS es_comercio,
         MAX(CASE WHEN edge_type IN ('SOCIETARIA', 'FAMILIAR') THEN 1 ELSE 0 END) AS estructural,
         SUM(COALESCE(monto_total, 0)) AS m, SUM(n_ops) AS n
  FROM basef GROUP BY node_id, nbr_id
),
rv AS (
  SELECT node_id, nbr_id,
         ROW_NUMBER() OVER (PARTITION BY node_id ORDER BY estructural DESC, m DESC, n DESC, nbr_id) AS rn,
         ROW_NUMBER() OVER (PARTITION BY node_id, es_comercio ORDER BY m DESC, n DESC, nbr_id) AS rn_grupo,
         es_comercio,
         COUNT(*) OVER (PARTITION BY node_id) AS n_vecinos_periodo
  FROM vec
)
SELECT b.*, rv.rn, rv.n_vecinos_periodo
FROM basef b JOIN rv ON b.node_id = rv.node_id AND b.nbr_id = rv.nbr_id
WHERE rv.rn <= {int(max_vecinos)} AND (rv.es_comercio = 0 OR rv.rn_grupo <= {int(max_comercios)})
"""


def _filtro_periodo(desde: str, hasta: str) -> str:
    """Periodo exacto leyendo lo minimo: meses completos con filas grano MES y solo los dias de los
    meses parciales (bordes del rango) con filas grano DIA. Estructurales por vigencia."""
    d, h = date.fromisoformat(desde), date.fromisoformat(hasta)
    mes_ini = d if d.day == 1 else _primero_mes_siguiente(d)
    sig = h + timedelta(days=1)
    mes_fin_excl = sig if sig.day == 1 else date(h.year, h.month, 1)  # primer dia NO cubierto por meses completos
    return (f"(grano = 'ESTATICO' AND fecha_hasta >= DATE '{desde}' AND fecha_desde <= DATE '{hasta}')"
            f" OR (grano = 'MES' AND periodo >= DATE '{mes_ini}' AND periodo < DATE '{mes_fin_excl}')"
            f" OR (grano = 'DIA' AND periodo BETWEEN DATE '{desde}' AND DATE '{hasta}'"
            f" AND (periodo < DATE '{mes_ini}' OR periodo >= DATE '{mes_fin_excl}'))")


def _primero_mes_siguiente(d: date) -> date:
    return date(d.year + (d.month == 12), d.month % 12 + 1, 1)


def _sql_nodos(ids) -> str:
    return f"SELECT * FROM {CFG.t('grafo_nodos')} WHERE node_id IN ({_lista_sql(ids)})"


# ---------------------------------------------------------------------------
# Expansion
# ---------------------------------------------------------------------------

def _expandible(tipo, grado, expandir_comercios, hub_grado) -> bool:
    if tipo == "COMERCIO" and not expandir_comercios:
        return False
    return (grado or 0) <= hub_grado or (tipo == "COMERCIO" and expandir_comercios)


def explorar(ids, saltos=2, desde=None, hasta=None, tipos=None, expandir_comercios=False,
             hub_grado=None, max_nodos=None, max_vecinos=None, monto_min=0, contexto_ids=None,
             max_comercios=None, token=None) -> dict:
    t0 = time.time()
    R = repo()
    semillas = normalizar_ids(ids)
    if not semillas:
        raise ValueError("Ingresa al menos un RUT o ID de nodo")
    contexto = [c for c in normalizar_ids(contexto_ids or []) if c not in semillas]
    saltos = max(0, min(int(saltos), CFG.max_saltos))
    desde, hasta = _fecha(desde), _fecha(hasta)
    tipos = _tipos(tipos)
    hub_grado = int(hub_grado or CFG.hub_grado)
    max_nodos = max(10, min(int(max_nodos or CFG.max_nodos), CFG.max_nodos_tope))
    max_vecinos = max(1, min(int(max_vecinos or CFG.max_vecinos), 500))
    max_comercios = max(0, min(int(CFG.max_comercios if max_comercios is None else max_comercios), 500))
    n_consultas = 0

    info_sem = {f["node_id"]: f for f in R.consultar(_sql_nodos(semillas), token)}
    n_consultas += 1
    encontrados = [s for s in semillas if s in info_sem]
    no_encontrados = [s for s in semillas if s not in info_sem]

    salto = {s: 0 for s in encontrados}
    meta_nodo = {s: (info_sem[s]["node_type"], info_sem[s].get("grado_total")) for s in encontrados}
    aristas: dict[tuple, dict] = {}
    vecinos_ocultos: dict[str, int] = {}
    no_expandidos: set[str] = set()
    truncado = False
    frontera = list(encontrados)

    def agregar_arista(f):
        clave = (f["src_id"], f["dst_id"], f["edge_type"], f["subtipo"] or "")
        if clave not in aristas:
            aristas[clave] = f

    for h in range(1, saltos + 1):
        expandir = []
        for n in frontera:
            tipo, grado = meta_nodo.get(n, (None, 0))
            if h == 1 and n in encontrados:  # las semillas siempre se expanden (con tope de vecinos)
                expandir.append(n)
            elif _expandible(tipo, grado, expandir_comercios, hub_grado):
                expandir.append(n)
            else:
                no_expandidos.add(n)
        if not expandir:
            break
        filas = R.consultar(_sql_vecindario(expandir, desde, hasta, tipos, monto_min, max_vecinos,
                                                max_comercios=max_comercios), token)
        n_consultas += 1
        nuevos = []
        filas.sort(key=lambda f: (f["rn"], f["node_id"]))  # los vecinos mas relevantes entran primero
        for f in filas:
            vecinos_ocultos[f["node_id"]] = max(0, int(f["n_vecinos_periodo"]) - max_vecinos)
            nb = f["nbr_id"]
            if nb not in salto:
                if len(salto) >= max_nodos:
                    truncado = True
                    continue
                salto[nb] = h
                meta_nodo[nb] = (f["nbr_type"], f["nbr_grado"])
                nuevos.append(nb)
            agregar_arista(f)
        frontera = nuevos
        if truncado or not frontera:
            break

    # aristas entre nodos del ultimo salto (y con el contexto ya dibujado en pantalla)
    for c in contexto:
        salto.setdefault(c, -1)
    ultimos = [n for n in (frontera + contexto) if _expandible(*meta_nodo.get(n, (None, 0)), expandir_comercios, hub_grado)
               or n in contexto]
    # los hubs (p.ej. comercios masivos) no reciben aristas extra: conectarian a casi todos y ensucian la vista
    no_hubs = [n for n in salto if n in contexto or n in encontrados
               or _expandible(*meta_nodo.get(n, (None, 0)), expandir_comercios, hub_grado)]
    if ultimos and len(no_hubs) > 1:
        for i in range(0, len(ultimos), 300):
            filas = R.consultar(_sql_vecindario(ultimos[i:i + 300], desde, hasta, tipos, monto_min, max_vecinos,
                                                solo_vecinos=no_hubs, max_comercios=max_comercios), token)
            n_consultas += 1
            for f in filas:
                agregar_arista(f)

    ids_nodos = list(salto)
    info = {}
    for i in range(0, len(ids_nodos), 500):
        for f in R.consultar(_sql_nodos(ids_nodos[i:i + 500]), token):
            info[f["node_id"]] = f
        n_consultas += 1

    # indicadores del periodo (para todos los nodos visibles) y patrones en que participan
    indicadores = _indicadores_periodo(R, ids_nodos, info, desde, hasta, token)
    n_consultas += 2
    pat = _patrones_de(R, ids_nodos, token)
    n_consultas += 1
    for n in ids_nodos:
        if n in info:
            info[n].update(indicadores.get(n, {}))
            info[n]["patrones"] = pat.get(n, [])

    G = _armar_multigrafo(salto, info, aristas, encontrados, vecinos_ocultos, no_expandidos)
    salida = _a_cytoscape(G)
    salida["stats"] = {
        "nodos": G.number_of_nodes(), "aristas": G.number_of_edges(), "semillas": encontrados,
        "no_encontrados": no_encontrados, "truncado": truncado, "max_nodos": max_nodos,
        "no_expandidos": sorted(no_expandidos), "consultas_sql": n_consultas,
        "ms": int((time.time() - t0) * 1000), "desde": desde, "hasta": hasta,
    }
    return salida


# ---------------------------------------------------------------------------
# Indicadores y score del periodo elegido
# ---------------------------------------------------------------------------

_META_CACHE: dict = {}


def _meta_valor(R, clave, defecto, token=None):
    """Lee un valor de grafo_meta (cacheado 10 min)."""
    ahora = time.time()
    if not _META_CACHE or ahora - _META_CACHE.get("_ts", 0) > 600:
        _META_CACHE.clear()
        _META_CACHE.update({f["clave"]: f["valor"] for f in R.consultar(f"SELECT clave, valor FROM {CFG.t('grafo_meta')}", token)})
        _META_CACHE["_ts"] = ahora
    return _META_CACHE.get(clave, defecto)


def _indicadores_periodo(R, ids, info, desde, hasta, token) -> dict:
    """Recalcula, solo para los nodos visibles, los indicadores que dependen del periodo y un score del
    periodo con las mismas reglas del job (las que dependen de flujos usan el periodo; las estaticas
    como PEP o listas se mantienen). Para nodos con indice truncado los flujos son parciales."""
    if not ids:
        return {}
    umbral = float(_meta_valor(R, "umbral_fraccionamiento", 5_000_000, token))
    out: dict[str, dict] = {}
    for i in range(0, len(ids), 500):
        bloque = ids[i:i + 500]
        filas = R.consultar(f"""
SELECT node_id,
  SUM(CASE WHEN edge_type = 'TRANSFERENCIA' AND direccion = 'IN'  THEN n_ops END)       AS p_trf_in_n,
  SUM(CASE WHEN edge_type = 'TRANSFERENCIA' AND direccion = 'IN'  THEN monto_total END) AS p_trf_in_monto,
  COUNT(DISTINCT CASE WHEN edge_type = 'TRANSFERENCIA' AND direccion = 'IN'  THEN nbr_id END) AS p_trf_in_contrapartes,
  SUM(CASE WHEN edge_type = 'TRANSFERENCIA' AND direccion = 'OUT' THEN n_ops END)       AS p_trf_out_n,
  SUM(CASE WHEN edge_type = 'TRANSFERENCIA' AND direccion = 'OUT' THEN monto_total END) AS p_trf_out_monto,
  COUNT(DISTINCT CASE WHEN edge_type = 'TRANSFERENCIA' AND direccion = 'OUT' THEN nbr_id END) AS p_trf_out_contrapartes,
  SUM(CASE WHEN edge_type = 'COMPRA_TC' AND direccion = 'OUT' THEN monto_total END)     AS p_compras_tc_monto,
  SUM(CASE WHEN edge_type = 'COMPRA_TD' AND direccion = 'OUT' THEN monto_total END)     AS p_compras_td_monto,
  COUNT(DISTINCT CASE WHEN edge_type = 'DISPOSITIVO' AND direccion = 'IN' THEN nbr_id END)  AS p_dispositivo_n_ruts
FROM {CFG.t('grafo_adyacencia')}
WHERE node_id IN ({_lista_sql(bloque)})
  AND edge_type IN ('TRANSFERENCIA', 'COMPRA_TC', 'COMPRA_TD', 'DISPOSITIVO')
  AND ({_filtro_periodo(desde, hasta)})
GROUP BY node_id""", token)
        for f in filas:
            out[f["node_id"]] = {k: (v or 0) for k, v in f.items() if k != "node_id"}
        ent = [n for n in bloque if (info.get(n) or {}).get("node_type") in ("PERSONA", "EMPRESA")]
        if ent:
            for f in R.consultar(f"""
SELECT dst_id AS node_id, COUNT(*) AS p_bajo_umbral_n, COUNT(DISTINCT src_id) AS p_bajo_umbral_origenes
FROM {CFG.t('grafo_detalle_eventos')}
WHERE dst_id IN ({_lista_sql(ent)}) AND edge_type = 'TRANSFERENCIA'
  AND fecha BETWEEN DATE '{desde}' AND DATE '{hasta}'
  AND monto >= {umbral * 0.88} AND monto < {umbral}
GROUP BY dst_id""", token):
                out.setdefault(f["node_id"], {}).update(p_bajo_umbral_n=f["p_bajo_umbral_n"],
                                                        p_bajo_umbral_origenes=f["p_bajo_umbral_origenes"])
    claves = ["p_trf_in_n", "p_trf_in_monto", "p_trf_in_contrapartes", "p_trf_out_n", "p_trf_out_monto",
              "p_trf_out_contrapartes", "p_compras_tc_monto", "p_compras_td_monto", "p_dispositivo_n_ruts",
              "p_bajo_umbral_n", "p_bajo_umbral_origenes"]
    for n in ids:
        d = out.setdefault(n, {})
        for k in claves:
            d.setdefault(k, 0)
        ti, to = d.get("p_trf_in_monto") or 0, d.get("p_trf_out_monto") or 0
        d["p_ratio_pasamanos"] = round(min(ti, to) / max(ti, to), 3) if ti > 0 and to > 0 else 0.0
        d["p_parcial"] = bool((info.get(n) or {}).get("indice_truncado"))
        d["score_periodo"], d["motivos_periodo"] = _score_periodo(info.get(n) or {}, d)
    return out


def _score_periodo(n: dict, p: dict) -> tuple[int, str]:
    """Mismas reglas que construccion.agregar_score. Reglas de flujo -> periodo; estaticas -> igual."""
    t = n.get("node_type")
    reglas = []
    if t in ("PERSONA", "EMPRESA"):
        n_al = (n.get("n_alertas_fraude") or 0) + (n.get("n_alertas_pla") or 0)
        mx = n.get("max_ruts_por_dispositivo") or 0
        reglas = [
            (n.get("en_lista_restrictiva"), 30, "En lista restrictiva"),
            (n.get("es_pep"), 15, "PEP"),
            (n.get("familiar_de_pep"), 10, "Familiar de PEP"),
            (n_al > 0, 15, f"Alertas previas: {n_al}"),
            (p.get("p_ratio_pasamanos", 0) >= 0.8 and (p.get("p_trf_in_monto") or 0) >= 2_000_000, 20,
             "Pasamanos en el periodo: sale casi todo lo que entra"),
            ((n.get("antiguedad_cliente_meses") is not None and n["antiguedad_cliente_meses"] < 6)
             and (p.get("p_trf_in_monto") or 0) >= 3_000_000, 15, "Cuenta nueva con alto flujo entrante en el periodo"),
            ((p.get("p_bajo_umbral_origenes") or 0) >= 5, 25,
             f"Recibe fraccionado bajo umbral desde {p.get('p_bajo_umbral_origenes')} origenes en el periodo"),
            (mx >= 6, 25, f"Comparte dispositivo con {mx - 1} RUT"),
            (4 <= mx <= 5, 10, f"Comparte dispositivo con {mx - 1} RUT"),
            (t == "EMPRESA" and (n.get("antiguedad_empresa_meses") or 999) < 30 and (p.get("p_trf_in_monto") or 0) >= 50_000_000,
             15, "Empresa reciente con alto flujo en el periodo"),
            (t == "PERSONA" and (n.get("n_empresas_vinculadas") or 0) >= 3 and (n.get("renta_estimada") or 0) < 700_000, 20,
             "Vinculado a 3+ empresas con renta baja (posible testaferro)"),
        ]
    elif t == "DISPOSITIVO":
        k = p.get("p_dispositivo_n_ruts") or 0
        reglas = [(k >= 6, min(100, k * 8 + 20), f"Usado por {k} RUT en el periodo"),
                  (4 <= k <= 5, 25, f"Usado por {k} RUT en el periodo")]
    elif t == "COMERCIO":
        reglas = [(n.get("riesgo_rubro") == "alto", 40, "Rubro de alto riesgo"),
                  (n.get("riesgo_rubro") == "medio", 15, "Rubro de riesgo medio")]
    puntos = sum(pts for c, pts, _ in reglas if c)
    return int(min(100, puntos)), " | ".join(m for c, _, m in reglas if c)


def _patrones_de(R, ids, token) -> dict:
    out: dict[str, list] = {}
    for i in range(0, len(ids), 500):
        for f in R.consultar(f"SELECT node_id, id_hallazgo, patron, titulo, tipo, rol FROM {CFG.t('grafo_patrones_nodos')} "
                             f"WHERE node_id IN ({_lista_sql(ids[i:i + 500])})", token):
            out.setdefault(f["node_id"], []).append({k: f[k] for k in ("id_hallazgo", "patron", "titulo", "tipo", "rol")})
    return out


def _armar_multigrafo(salto, info, aristas, semillas, ocultos, no_expandidos) -> nx.MultiDiGraph:
    G = nx.MultiDiGraph()
    for n, h in salto.items():
        attrs = dict(info.get(n, {"node_id": n, "node_type": "DESCONOCIDO", "label": n}))
        attrs.update(salto=h, semilla=n in semillas, vecinos_ocultos=ocultos.get(n, 0),
                     no_expandido=n in no_expandidos)
        G.add_node(n, **attrs)
    for (s, d, t, st), f in aristas.items():
        if s in G and d in G:
            attrs = {k: f.get(k) for k in ("edge_type", "subtipo", "dirigida", "n_ops", "monto_total", "monto_max",
                                           "fecha_desde", "fecha_hasta")}
            try:
                attrs["attrs"] = json.loads(f["attrs"]) if f.get("attrs") else {}
            except (TypeError, ValueError):
                attrs["attrs"] = {}
            G.add_edge(s, d, key=f"{t}|{st}", **attrs)

    # metricas locales del subgrafo
    U = nx.Graph(G)
    if U.number_of_nodes() > 2:
        k = None if U.number_of_nodes() <= 300 else 150
        bc = nx.betweenness_centrality(U, k=k, seed=1)
    else:
        bc = {n: 0.0 for n in U}
    flujo_in, flujo_out = defaultdict(float), defaultdict(float)
    for s, d, a in G.edges(data=True):
        if a["edge_type"] == "TRANSFERENCIA" and a.get("monto_total"):
            flujo_out[s] += a["monto_total"]
            flujo_in[d] += a["monto_total"]
    for n in G.nodes:
        G.nodes[n]["sub_grado"] = U.degree(n) if n in U else 0
        G.nodes[n]["sub_intermediacion"] = round(bc.get(n, 0.0), 4)
        G.nodes[n]["sub_trf_in"] = flujo_in[n]
        G.nodes[n]["sub_trf_out"] = flujo_out[n]
    return G


def _a_cytoscape(G: nx.MultiDiGraph) -> dict:
    nodes = [{"data": {"id": n, **a}} for n, a in G.nodes(data=True)]
    edges = []
    for s, d, k, a in G.edges(keys=True, data=True):
        edges.append({"data": {"id": f"{s}>{d}|{k}", "source": s, "target": d, **a}})
    return {"nodes": nodes, "edges": edges}


# ---------------------------------------------------------------------------
# Otros endpoints
# ---------------------------------------------------------------------------

def eventos(src, dst, edge_type, desde, hasta, token=None) -> dict:
    src, dst = normalizar_ids([src])[0], normalizar_ids([dst])[0]
    if edge_type not in TIPOS:
        raise ValueError("Tipo de arista no valido")
    if edge_type in ESTRUCTURALES:
        return {"eventos": [], "serie": [], "nota": "Relacion estructural: no tiene transacciones asociadas."}
    desde, hasta = _fecha(desde), _fecha(hasta)
    filtro = (f"src_id = '{src}' AND dst_id = '{dst}' AND edge_type = '{edge_type}' "
              f"AND fecha BETWEEN DATE '{desde}' AND DATE '{hasta}'")
    T = CFG.t("grafo_detalle_eventos")
    R = repo()
    ev = R.consultar(f"SELECT fecha_hora, monto, canal, detalle FROM {T} WHERE {filtro} "
                     f"ORDER BY fecha_hora DESC LIMIT {CFG.max_eventos}", token)
    serie = R.consultar(f"SELECT fecha, COUNT(*) AS n, SUM(monto) AS monto FROM {T} WHERE {filtro} "
                        f"GROUP BY fecha ORDER BY fecha", token)
    for e in ev:
        try:
            e["detalle"] = json.loads(e["detalle"]) if e.get("detalle") else {}
        except ValueError:
            pass
    return {"eventos": ev, "serie": serie, "limite": CFG.max_eventos}


def buscar(q: str, token=None) -> list[dict]:
    q = (q or "").strip()
    if len(q) < 3:
        return []
    limpio = re.sub(r"[^0-9A-Za-zÁÉÍÓÚÑáéíóúñ \-]", "", q).replace(".", "")
    if not limpio:
        return []
    T = CFG.t("grafo_nodos")
    return repo().consultar(
        f"SELECT node_id, node_type, label, score_riesgo FROM {T} "
        f"WHERE node_id LIKE '{limpio.upper()}%' OR lower(label) LIKE '%{limpio.lower()}%' "
        f"ORDER BY score_riesgo DESC LIMIT 15", token)


def meta(token=None) -> dict:
    R = repo()
    m = {f["clave"]: f["valor"] for f in R.consultar(f"SELECT clave, valor FROM {CFG.t('grafo_meta')}", token)}
    for k in ("tipos_arista",):
        if k in m:
            m[k] = json.loads(m[k])
    m["casos_demo"] = R.consultar(f"SELECT * FROM {CFG.t('grafo_casos_demo')} ORDER BY tipo, caso", token)
    m["patrones"] = R.consultar(
        f"SELECT id_hallazgo, patron, titulo, tipo, descripcion, nodo_principal, nodos, n_nodos, monto, fecha_desde, "
        f"fecha_hasta FROM {CFG.t('grafo_patrones')} ORDER BY patron, monto DESC LIMIT 500", token)
    for h in m["patrones"]:  # segun el conector, los arrays llegan como lista o como texto JSON
        if isinstance(h.get("nodos"), str):
            try:
                h["nodos"] = json.loads(h["nodos"])
            except ValueError:
                h["nodos"] = [x.strip(" \"'") for x in h["nodos"].strip("[]").split(",") if x.strip()]
    m["limites"] = {"max_saltos": CFG.max_saltos, "max_comercios": CFG.max_comercios, "max_nodos": CFG.max_nodos, "max_nodos_tope": CFG.max_nodos_tope,
                    "max_vecinos": CFG.max_vecinos, "hub_grado": CFG.hub_grado}
    m["backend"] = CFG.backend
    m["auth"] = CFG.auth
    return m
