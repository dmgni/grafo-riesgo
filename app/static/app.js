/* Red de Relaciones PLA / Fraude - frontend (Cytoscape.js, sin dependencias externas) */
(() => {
"use strict";

const $ = (s) => document.querySelector(s);
const ESTADO = { meta: null, saltos: 2, ultimoPedido: null, seleccion: null, colorPor: "ventana" };

const TIPO_NODO = {
  PERSONA:     { forma: "ellipse",         fondo: "#dbeafe", borde: "#3b82f6", nombre: "Persona" },
  EMPRESA:     { forma: "round-rectangle", fondo: "#ede9fe", borde: "#7c3aed", nombre: "Empresa" },
  DISPOSITIVO: { forma: "diamond",         fondo: "#d1fae5", borde: "#059669", nombre: "Dispositivo" },
  COMERCIO:    { forma: "hexagon",         fondo: "#fef3c7", borde: "#d97706", nombre: "Comercio" },
  DESCONOCIDO: { forma: "ellipse",         fondo: "#f3f4f6", borde: "#9ca3af", nombre: "Otro" },
};
const TIPO_ARISTA_DEF = {
  TRANSFERENCIA: { color: "#2563eb", nombre: "Transferencias", linea: "solid" },
  COMPRA_TC:     { color: "#ea580c", nombre: "Compras TC", linea: "solid" },
  COMPRA_TD:     { color: "#ca8a04", nombre: "Compras TD", linea: "solid" },
  SOCIETARIA:    { color: "#7c3aed", nombre: "Societarias", linea: "solid" },
  FAMILIAR:      { color: "#db2777", nombre: "Familiares", linea: "dashed" },
  DISPOSITIVO:   { color: "#059669", nombre: "Dispositivos", linea: "dotted" },
};

// ------------------------------------------------------------------ formato
const nf = new Intl.NumberFormat("es-CL");
const clp = (v) => (v == null ? "—" : "$" + nf.format(Math.round(v)));
const clpCorto = (v) => {
  if (v == null) return "";
  const a = Math.abs(v);
  if (a >= 1e9) return "$" + (v / 1e9).toFixed(1).replace(".", ",") + "MM";
  if (a >= 1e6) return "$" + (v / 1e6).toFixed(1).replace(".", ",") + "M";
  if (a >= 1e3) return "$" + Math.round(v / 1e3) + "K";
  return "$" + Math.round(v);
};
const num = (v) => (v == null ? "—" : nf.format(v));
const fecha = (s) => (!s ? "—" : s.startsWith("9999") ? "vigente" : s.startsWith("1900") ? "—" : s.slice(0, 10));
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const colorScore = (s) => (s >= 60 ? "#dc2626" : s >= 30 ? "#f59e0b" : "#94a3b8");
const iso = (d) => d.toISOString().slice(0, 10);

async function api(ruta, cuerpo) {
  const r = await fetch(ruta, cuerpo ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(cuerpo) } : {});
  if (!r.ok) {
    let msg = r.statusText;
    try { msg = (await r.json()).detail || msg; } catch (_) {}
    throw new Error(msg);
  }
  return r.json();
}

// ------------------------------------------------------------------ cytoscape
const cy = cytoscape({
  container: $("#cy"),
  minZoom: 0.08, maxZoom: 4,
  style: [
    { selector: "node", style: {
        "shape": (n) => (TIPO_NODO[n.data("node_type")] || TIPO_NODO.DESCONOCIDO).forma,
        "background-color": (n) => (TIPO_NODO[n.data("node_type")] || TIPO_NODO.DESCONOCIDO).fondo,
        "border-color": (n) => (n.data("_score") >= 30 ? colorScore(n.data("_score")) : (TIPO_NODO[n.data("node_type")] || TIPO_NODO.DESCONOCIDO).borde),
        "border-width": (n) => (n.data("_score") >= 60 ? 5 : n.data("_score") >= 30 ? 3.5 : 1.5),
        "width": (n) => tamNodo(n), "height": (n) => tamNodo(n),
        "label": "data(_label)", "font-size": 9, "color": "#1f2937",
        "text-valign": "bottom", "text-margin-y": 3, "text-wrap": "wrap", "text-max-width": 110,
        "text-background-color": "#ffffff", "text-background-opacity": 0.75, "text-background-padding": 1,
        "min-zoomed-font-size": 7, "overlay-padding": 4,
    }},
    { selector: "node[?semilla]", style: {
        "underlay-color": "#1d4ed8", "underlay-padding": 7, "underlay-opacity": 0.22, "underlay-shape": "ellipse",
        "font-weight": "bold", "font-size": 10,
    }},
    { selector: "node[?no_expandido]", style: { "background-image": "none", "border-style": "double" } },
    { selector: "edge", style: {
        "curve-style": "bezier", "control-point-step-size": 22,
        "line-color": "data(_color)", "target-arrow-color": "data(_color)",
        "target-arrow-shape": (e) => (e.data("dirigida") ? "triangle" : "none"), "arrow-scale": 0.8,
        "line-style": "data(_linea)", "width": "data(_ancho)", "opacity": 0.85,
        "label": "data(_etq)", "font-size": 8, "color": "#374151", "text-rotation": "autorotate",
        "text-background-color": "#fff", "text-background-opacity": 0.8, "text-background-padding": 1,
        "min-zoomed-font-size": 7,
    }},
    { selector: ".atenuado", style: { "opacity": 0.12, "text-opacity": 0 } },
    { selector: ".bajo-score", style: { "opacity": 0.18 } },
    { selector: "node:selected", style: { "overlay-color": "#1d4ed8", "overlay-opacity": 0.15 } },
    { selector: "edge:selected", style: { "width": (e) => e.data("_ancho") + 2.5, "opacity": 1 } },
    { selector: "node.marcado", style: {
        "underlay-color": "#facc15", "underlay-padding": 9, "underlay-opacity": 0.55, "underlay-shape": "ellipse",
        "font-weight": "bold",
    }},
    { selector: "node.en-patron", style: {
        "underlay-color": "#9333ea", "underlay-padding": 8, "underlay-opacity": 0.35, "underlay-shape": "ellipse",
    }},
    { selector: ".sin-etiqueta", style: { "label": "" } },
  ],
});

window.grafoCy = cy; // acceso para pruebas y consola

function tamNodo(n) {
  const base = n.data("node_type") === "DISPOSITIVO" ? 24 : n.data("node_type") === "COMERCIO" ? 28 : 30;
  return base + Math.min(26, Math.sqrt(n.data("sub_grado") || 0) * 4) + (n.data("semilla") ? 6 : 0);
}

function prepararElementos(data) {
  const montos = data.edges.map((e) => e.data.monto_total || 0).filter((x) => x > 0);
  const maxLog = Math.log10(Math.max(10, ...montos));
  const campo = ESTADO.colorPor === "periodo" ? "score_periodo" : "score_riesgo";
  data.nodes.forEach((n) => {
    const d = n.data;
    d._score = d[campo] ?? d.score_riesgo ?? 0;
    const corto = (d.label || d.id).length > 26 ? (d.label || d.id).slice(0, 25) + "…" : d.label || d.id;
    d._label = d.node_type === "PERSONA" || d.node_type === "EMPRESA" ? `${corto}\n${d.id}` : corto;
  });
  data.edges.forEach((e) => {
    const d = e.data, def = TIPO_ARISTA_DEF[d.edge_type] || { color: "#64748b", linea: "solid" };
    d._color = def.color; d._linea = def.linea;
    d._ancho = d.monto_total > 0 ? 1.2 + 6 * (Math.log10(d.monto_total) / maxLog) ** 3 : (d.edge_type === "SOCIETARIA" ? 2.5 : 1.8);
    d._monto = d.monto_total ? clpCorto(d.monto_total) : "";
    d._etq = "";
  });
  return [...data.nodes, ...data.edges];
}

function correrLayout(nombre, animar = true) {
  if (!cy.elements().length) return;
  const maxSalto = Math.max(0, ...cy.nodes().map((n) => n.data("salto") || 0));
  const opciones = {
    cose: { name: "cose", animate: animar ? "end" : false, animationDuration: 400, idealEdgeLength: () => 90,
            nodeRepulsion: () => 9000, edgeElasticity: () => 80, gravity: 0.25, numIter: 1500, nodeDimensionsIncludeLabels: true,
            randomize: true, padding: 40 },
    concentric: { name: "concentric", concentric: (n) => maxSalto - Math.max(0, n.data("salto")), levelWidth: () => 1,
                  minNodeSpacing: 28, animate: animar, padding: 40 },
    breadthfirst: { name: "breadthfirst", roots: cy.nodes("[?semilla]"), directed: false, spacingFactor: 1.1, animate: animar, padding: 40 },
    circle: { name: "circle", animate: animar, padding: 40 },
    grid: { name: "grid", animate: animar, padding: 40 },
  };
  cy.layout(opciones[nombre] || opciones.cose).run();
}

// ------------------------------------------------------------------ tooltip
const tip = $("#tooltip");
function filas(pares) {
  return "<table>" + pares.filter(([, v]) => v !== undefined && v !== null && v !== "").map(([k, v]) => `<tr><td>${esc(k)}</td><td>${v}</td></tr>`).join("") + "</table>";
}
function htmlNodo(d) {
  const t = TIPO_NODO[d.node_type] || TIPO_NODO.DESCONOCIDO;
  const sp = d.score_periodo ?? 0;
  let pares = [["Score 90 días", `<b style="color:${colorScore(d.score_riesgo)}">${d.score_riesgo ?? 0}</b>`],
               ["Score del periodo", `<b style="color:${colorScore(sp)}">${sp}</b>${d.p_parcial ? " <i>(parcial)</i>" : ""}`]];
  if (d.node_type === "PERSONA" || d.node_type === "EMPRESA") {
    pares.push(["Cliente", d.es_cliente ? "Sí" : "No"], ["Segmento", esc(d.segmento)],
      [d.node_type === "PERSONA" ? "Edad" : "Antigüedad", d.node_type === "PERSONA" ? d.edad : d.antiguedad_empresa_meses != null ? d.antiguedad_empresa_meses + " meses" : null],
      ["Trf. entrantes periodo", d.p_trf_in_n ? `${num(d.p_trf_in_n)} · ${clp(d.p_trf_in_monto)}` : "—"],
      ["Trf. salientes periodo", d.p_trf_out_n ? `${num(d.p_trf_out_n)} · ${clp(d.p_trf_out_monto)}` : "—"],
      [`Trf. entrantes ${ESTADO.meta?.ventana_dias || ""}d`, d.trf_in_n ? `${num(d.trf_in_n)} · ${clp(d.trf_in_monto)}` : "—"],
      [`Trf. salientes ${ESTADO.meta?.ventana_dias || ""}d`, d.trf_out_n ? `${num(d.trf_out_n)} · ${clp(d.trf_out_monto)}` : "—"],
      ["Dispositivos", d.n_dispositivos], ["Empresas vinc.", d.n_empresas_vinculadas || null]);
    if (d.es_pep) pares.push(["PEP", "<b>Sí</b>"]);
  } else if (d.node_type === "DISPOSITIVO") {
    pares.push(["RUT que lo usan", d.dispositivo_n_ruts], ["Sesiones", num(d.dispositivo_n_sesiones)], ["IPs distintas", d.dispositivo_n_ips],
      ["Tipo / SO", esc([d.dispositivo_tipo, d.dispositivo_so].filter(Boolean).join(" · "))],
      ["Uso", `${fecha(d.dispositivo_primer_uso)} → ${fecha(d.dispositivo_ultimo_uso)}`]);
  } else if (d.node_type === "COMERCIO") {
    pares.push(["Rubro", esc(d.rubro)], ["MCC", d.mcc], ["Riesgo rubro", esc(d.riesgo_rubro)], ["Clientes (ventana)", num(d.comercio_clientes_ventana)]);
  }
  pares.push(["Salto", d.salto >= 0 ? d.salto : "contexto"]);
  if (d.vecinos_ocultos) pares.push(["Vecinos ocultos", `${num(d.vecinos_ocultos)} (tope)`]);
  if (d.no_expandido) pares.push(["", "<i>Hub: no se expandió</i>"]);
  if (d.patrones?.length) pares.push(["Patrones", `<b style="color:#c084fc">${d.patrones.map((p) => esc(p.titulo)).join("<br>")}</b>`]);
  if (d.indice_truncado) pares.push(["", `<i>Índice limitado a sus ${ESTADO.meta?.max_vecinos_indice || ""} vecinos principales</i>`]);
  const motTxt = ESTADO.colorPor === "periodo" ? d.motivos_periodo : d.motivos_riesgo;
  const mot = motTxt ? `<div class="motivos">⚑ ${esc(motTxt).replaceAll(" | ", "<br>⚑ ")}</div>` : "";
  return `<div class="t">${esc(d.label)}</div><div class="s">${t.nombre} · ${esc(d.id)}</div>${filas(pares)}${mot}`;
}
function htmlArista(d) {
  const def = TIPO_ARISTA_DEF[d.edge_type] || { nombre: d.edge_type };
  const nombre = (id) => esc(cy.getElementById(id).data("label") || id);
  const flecha = d.dirigida ? "→" : "↔";
  let pares = [];
  if (d.edge_type === "SOCIETARIA") {
    pares = [["Rol", esc(d.attrs?.rol || d.subtipo)], ["% participación", d.attrs?.pct_participacion != null ? d.attrs.pct_participacion + "%" : null],
             ["Vigencia", `${fecha(d.fecha_desde)} → ${fecha(d.fecha_hasta)}`]];
  } else if (d.edge_type === "FAMILIAR") {
    pares = [["Parentesco", esc((d.subtipo || "").replaceAll("_", " ").toLowerCase())], ["Fuente", esc(d.attrs?.fuente)]];
  } else if (d.edge_type === "DISPOSITIVO") {
    pares = [["Sesiones", num(d.n_ops)], ["Periodo", `${fecha(d.fecha_desde)} → ${fecha(d.fecha_hasta)}`]];
  } else {
    pares = [["Operaciones", num(d.n_ops)], ["Monto total", `<b>${clp(d.monto_total)}</b>`], ["Monto máximo", clp(d.monto_max)],
             ["Promedio", d.n_ops ? clp(d.monto_total / d.n_ops) : "—"], ["Periodo", `${fecha(d.fecha_desde)} → ${fecha(d.fecha_hasta)}`]];
  }
  return `<div class="t">${def.nombre}${d.subtipo ? " · " + esc(d.subtipo.replaceAll("_", " ").toLowerCase()) : ""}</div>
          <div class="s">${nombre(d.source)} ${flecha} ${nombre(d.target)}</div>${filas(pares)}`;
}
function moverTip(evt) {
  const p = evt.renderedPosition || { x: 0, y: 0 };
  const W = $(".canvas-wrap").clientWidth, H = $(".canvas-wrap").clientHeight;
  const w = tip.offsetWidth, h = tip.offsetHeight;
  let x = p.x + 16, y = p.y + 16;
  if (x + w > W - 8) x = p.x - w - 16;
  if (y + h > H - 8) y = Math.max(8, H - h - 8);
  tip.style.left = x + "px"; tip.style.top = y + "px";
}
cy.on("mouseover", "node", (e) => {
  tip.innerHTML = htmlNodo(e.target.data()); tip.style.display = "block"; moverTip(e);
  const vec = e.target.closedNeighborhood();
  cy.elements().not(vec).addClass("atenuado");
});
cy.on("mouseover", "edge", (e) => { tip.innerHTML = htmlArista(e.target.data()); tip.style.display = "block"; moverTip(e); });
cy.on("mousemove", "node, edge", moverTip);
cy.on("mouseout", "node, edge", () => { tip.style.display = "none"; cy.elements().removeClass("atenuado"); });
cy.on("tap", "node", (e) => mostrarNodo(e.target));
cy.on("tap", "edge", (e) => mostrarArista(e.target));
cy.on("dbltap", "node", (e) => expandir(e.target.id()));
cy.on("tap", (e) => { if (e.target === cy) limpiarDetalle(); });

// ------------------------------------------------------------------ detalle
const det = $("#detalle");
function limpiarDetalle() { det.innerHTML = `<div class="det-vacio"><h3>Detalle</h3><p class="muted">Selecciona un nodo o una relación.</p></div>`; }

const ETIQUETAS = {
  p_trf_in_n: "Trf. entrantes (n)", p_trf_in_monto: "Trf. entrantes ($)", p_trf_in_contrapartes: "Contrapartes entrantes",
  p_trf_out_n: "Trf. salientes (n)", p_trf_out_monto: "Trf. salientes ($)", p_trf_out_contrapartes: "Contrapartes salientes",
  p_ratio_pasamanos: "Ratio pasamanos", p_bajo_umbral_n: "Entrantes bajo umbral (n)", p_bajo_umbral_origenes: "Orígenes bajo umbral",
  p_compras_tc_monto: "Compras TC ($)", p_compras_td_monto: "Compras TD ($)", p_dispositivo_n_ruts: "RUT que lo usaron",
  node_id: "ID", node_type: "Tipo", rut: "RUT", es_cliente: "Cliente", segmento: "Segmento", comuna: "Comuna", region: "Región",
  actividad: "Actividad", renta_estimada: "Renta estimada", es_pep: "PEP", en_lista_restrictiva: "Lista restrictiva", edad: "Edad",
  antiguedad_empresa_meses: "Antigüedad empresa (meses)", antiguedad_cliente_meses: "Antigüedad cliente (meses)",
  rubro: "Rubro", mcc: "MCC", riesgo_rubro: "Riesgo rubro",
  trf_out_n: "Trf. salientes (n)", trf_out_monto: "Trf. salientes ($)", trf_out_contrapartes: "Contrapartes salientes",
  trf_in_n: "Trf. entrantes (n)", trf_in_monto: "Trf. entrantes ($)", trf_in_contrapartes: "Contrapartes entrantes",
  trf_in_bajo_umbral_n: "Entrantes bajo umbral (n)", trf_in_bajo_umbral_origenes: "Orígenes bajo umbral",
  ratio_pasamanos: "Ratio pasamanos", compras_tc_n: "Compras TC (n)", compras_tc_monto: "Compras TC ($)",
  compras_tc_monto_30d: "Compras TC últimos 30 d ($)", compras_td_n: "Compras TD (n)", compras_td_monto: "Compras TD ($)",
  compras_alto_riesgo_monto: "Compras rubros alto riesgo ($)", comercio_clientes_ventana: "Clientes en ventana",
  comercio_ventas_ventana: "Ventas en ventana ($)", n_dispositivos: "Dispositivos usados",
  max_ruts_por_dispositivo: "Máx. RUT por dispositivo", dispositivo_n_ruts: "RUT que lo usan", dispositivo_n_sesiones: "Sesiones",
  dispositivo_primer_uso: "Primer uso", dispositivo_ultimo_uso: "Último uso", dispositivo_n_ips: "IPs distintas",
  dispositivo_tipo: "Tipo", dispositivo_so: "Sistema operativo", n_empresas_vinculadas: "Empresas vinculadas",
  n_socios_y_rep: "Socios y rep. legales", n_familiares: "Familiares", familiar_de_pep: "Familiar de PEP",
  n_alertas_fraude: "Alertas fraude", n_alertas_pla: "Alertas PLA", alerta_abierta: "Alerta abierta",
  grado_total: "Grado total (histórico)", es_hub: "Hub", indice_truncado: "Índice truncado a top vecinos", pagerank_trf: "PageRank transferencias", comunidad: "Comunidad",
  tam_comunidad: "Tamaño comunidad", sub_grado: "Grado en esta vista", sub_intermediacion: "Intermediación en esta vista",
  sub_trf_in: "Trf. entrantes en vista ($)", sub_trf_out: "Trf. salientes en vista ($)", salto: "Salto desde semilla",
  vecinos_ocultos: "Vecinos ocultos por tope", fecha_ref_features: "Fecha de referencia features", ventana_dias: "Ventana features (días)",
};
const ENT = ["PERSONA", "EMPRESA"];
const GRUPOS = [  // [titulo, claves, tipos de nodo donde aplica]
  ["Indicadores del periodo elegido", ["p_trf_in_n", "p_trf_in_monto", "p_trf_in_contrapartes", "p_trf_out_n", "p_trf_out_monto",
                                       "p_trf_out_contrapartes", "p_ratio_pasamanos", "p_bajo_umbral_n", "p_bajo_umbral_origenes",
                                       "p_compras_tc_monto", "p_compras_td_monto"], ENT],
  ["Indicadores del periodo elegido", ["p_dispositivo_n_ruts"], ["DISPOSITIVO"]],
  ["Identificación", ["node_id", "rut", "node_type", "es_cliente", "segmento", "actividad", "comuna", "region", "edad", "antiguedad_empresa_meses",
                      "antiguedad_cliente_meses", "renta_estimada"], ENT],
  ["Identificación", ["node_id", "node_type", "rubro", "mcc", "riesgo_rubro", "comuna", "region"], ["COMERCIO"]],
  ["Identificación", ["node_id", "node_type"], ["DISPOSITIVO"]],
  ["Señales de riesgo", ["es_pep", "familiar_de_pep", "en_lista_restrictiva", "n_alertas_fraude", "n_alertas_pla", "alerta_abierta", "ratio_pasamanos",
                         "trf_in_bajo_umbral_n", "trf_in_bajo_umbral_origenes", "max_ruts_por_dispositivo", "compras_alto_riesgo_monto", "compras_tc_monto_30d"], ENT],
  ["Comportamiento (ventana)", ["trf_in_n", "trf_in_monto", "trf_in_contrapartes", "trf_out_n", "trf_out_monto", "trf_out_contrapartes",
                                "compras_tc_n", "compras_tc_monto", "compras_td_n", "compras_td_monto"], ENT],
  ["Comportamiento (ventana)", ["comercio_clientes_ventana", "comercio_ventas_ventana"], ["COMERCIO"]],
  ["Dispositivo", ["dispositivo_n_ruts", "dispositivo_n_sesiones", "dispositivo_n_ips", "dispositivo_tipo", "dispositivo_so", "dispositivo_primer_uso",
                   "dispositivo_ultimo_uso"], ["DISPOSITIVO"]],
  ["Red", ["n_dispositivos", "n_empresas_vinculadas", "n_socios_y_rep", "n_familiares", "pagerank_trf", "comunidad", "tam_comunidad"], ENT],
  ["Red", ["grado_total", "es_hub", "indice_truncado", "sub_grado", "sub_intermediacion", "sub_trf_in", "sub_trf_out", "salto", "vecinos_ocultos"], null],
  ["Metadatos", ["fecha_ref_features", "ventana_dias"], null],
];
function fmtValor(k, v) {
  if (v === null || v === undefined || v === "") return null;
  if (typeof v === "boolean") return v ? "Sí" : "No";
  if (k.startsWith("p_") && v === 0) return "0";
  if (k.endsWith("monto") || k.endsWith("_30d") || k.startsWith("sub_trf") || k === "renta_estimada" || k === "comercio_ventas_ventana") return clp(v);
  if (k === "ratio_pasamanos" || k === "p_ratio_pasamanos" || k === "pagerank_trf") return Number(v).toFixed(2);
  if (k === "sub_intermediacion") return Number(v).toFixed(3);
  if (k.includes("uso") || k.startsWith("fecha")) return fecha(v);
  if (typeof v === "number") return num(v);
  return esc(v);
}

function mostrarNodo(n) {
  const d = n.data();
  const t = TIPO_NODO[d.node_type] || TIPO_NODO.DESCONOCIDO;
  const s = d.score_riesgo || 0, sp = d.score_periodo || 0;
  const barra = (titulo, v) => `<div class="score"><span class="muted" style="min-width:92px">${titulo}</span><div class="barra"><i style="width:${v}%;background:${colorScore(v)}"></i></div><b style="color:${colorScore(v)}">${v}</b></div>`;
  const lista = (txt) => txt ? `<ul class="motivos-lista">${txt.split(" | ").map((m) => `<li>${esc(m)}</li>`).join("")}</ul>` : "";
  const p = ESTADO.ultimoPedido || {};
  let html = `<div class="det"><h3>${esc(d.label)}</h3><div class="sub">${t.nombre} · ${esc(d.id)}</div>`;
  html += barra(`Score ${ESTADO.meta?.ventana_dias || 90} días`, s) + lista(d.motivos_riesgo);
  html += barra("Score periodo", sp) + `<div class="hint" style="margin:-2px 0 4px">${esc(p.desde || "")} → ${esc(p.hasta || "")}${d.p_parcial ? " · parcial: el índice guarda solo sus vecinos principales" : ""}</div>` + lista(d.motivos_periodo);
  if (d.patrones?.length) {
    html += `<div class="sec">Patrones detectados</div><ul class="motivos-lista" style="color:#7e22ce">${d.patrones.map((x) =>
      `<li><b>${esc(x.titulo)}</b> · ${x.rol === "principal" ? "nodo principal" : "participa"} <a href="#" data-hallazgo="${esc(x.id_hallazgo)}">ver</a></li>`).join("")}</ul>`;
  }
  const tags = [];
  if (d.semilla) tags.push(`<span class="tag">Semilla</span>`);
  if (d.es_pep) tags.push(`<span class="tag red">PEP</span>`);
  if (d.en_lista_restrictiva) tags.push(`<span class="tag red">Lista restrictiva</span>`);
  if (d.alerta_abierta) tags.push(`<span class="tag amb">Alerta abierta</span>`);
  if (d.no_expandido) tags.push(`<span class="tag amb">Hub no expandido</span>`);
  if (d.indice_truncado) tags.push(`<span class="tag amb" title="Este nodo tiene más vecinos de los que guarda el índice de consulta">Índice: top ${ESTADO.meta?.max_vecinos_indice || ""} vecinos</span>`);
  html += tags.join("");
  html += `<div class="acciones"><button data-a="expandir">Expandir 1 salto</button><button data-a="semilla">Usar como semilla</button>
           <button data-a="vecinos">Resaltar vecinos</button><button data-a="ocultar">Ocultar</button><button data-a="copiar">Copiar ID</button></div>`;
  for (const [titulo, claves, aplica] of GRUPOS) {
    if (aplica && !aplica.includes(d.node_type)) continue;
    const rows = claves.map((k) => [k, fmtValor(k, d[k])]).filter(([, v]) => v !== null);
    if (!rows.length) continue;
    html += `<div class="sec">${titulo}</div><table class="kv">${rows.map(([k, v]) => `<tr><td>${ETIQUETAS[k] || k}</td><td>${v}</td></tr>`).join("")}</table>`;
  }
  // relaciones del nodo en la vista
  const rel = n.connectedEdges().map((e) => e.data());
  if (rel.length) {
    const porTipo = {};
    rel.forEach((r) => { porTipo[r.edge_type] = porTipo[r.edge_type] || { n: 0, m: 0 }; porTipo[r.edge_type].n++; porTipo[r.edge_type].m += r.monto_total || 0; });
    html += `<div class="sec">Relaciones en la vista</div><table class="kv">${Object.entries(porTipo).map(([k, v]) =>
      `<tr><td><span style="color:${TIPO_ARISTA_DEF[k]?.color}">■</span> ${TIPO_ARISTA_DEF[k]?.nombre || k}</td><td>${v.n}${v.m ? " · " + clp(v.m) : ""}</td></tr>`).join("")}</table>`;
  }
  html += `</div>`;
  det.innerHTML = html;
  det.querySelectorAll("a[data-hallazgo]").forEach((a) => a.addEventListener("click", (ev) => { ev.preventDefault(); abrirHallazgo(a.dataset.hallazgo); }));
  det.querySelectorAll("button[data-a]").forEach((b) => b.addEventListener("click", () => {
    const a = b.dataset.a;
    if (a === "expandir") expandir(d.id);
    if (a === "semilla") { $("#ids").value = d.id; $("#form").requestSubmit(); }
    if (a === "vecinos") { cy.elements().addClass("atenuado"); n.closedNeighborhood().removeClass("atenuado"); setTimeout(() => cy.elements().removeClass("atenuado"), 2500); }
    if (a === "ocultar") { n.remove(); limpiarDetalle(); actualizarStats(); }
    if (a === "copiar") navigator.clipboard?.writeText(d.id);
  }));
}

async function mostrarArista(e) {
  const d = e.data();
  det.innerHTML = `<div class="det">${htmlArista(d).replace('class="t"', 'class="t" style="font-size:15px;font-weight:600"')
    .replace('class="s"', 'class="sub"').replace("<table>", '<table class="kv">')}<div id="eventos" class="muted" style="margin-top:12px">Cargando transacciones…</div></div>`;
  if (["SOCIETARIA", "FAMILIAR"].includes(d.edge_type)) { $("#eventos").textContent = "Relación estructural (sin transacciones asociadas)."; return; }
  const p = ESTADO.ultimoPedido;
  try {
    const r = await api("/api/eventos", { src: d.source, dst: d.target, edge_type: d.edge_type, desde: p.desde, hasta: p.hasta });
    const cont = $("#eventos");
    if (!cont) return;
    if (!r.eventos.length) { cont.textContent = "Sin transacciones en el periodo."; return; }
    const esDisp = d.edge_type === "DISPOSITIVO";
    let html = `<div class="sec">${esDisp ? "Sesiones por día" : "Monto por día"}</div>${svgSerie(r.serie, esDisp ? "n" : "monto")}`;
    html += `<div class="sec">Detalle (${r.eventos.length}${r.eventos.length >= r.limite ? "+, se muestran las últimas" : ""})</div><div class="ev-wrap"><table class="ev"><thead><tr><th>Fecha/hora</th>`;
    html += esDisp ? `<th>IP</th><th>Canal</th><th>Disp.</th></tr></thead><tbody>` : `<th class="num">Monto</th><th>Canal</th><th>Detalle</th></tr></thead><tbody>`;
    for (const ev of r.eventos) {
      const dt = ev.detalle || {};
      const fh = (ev.fecha_hora || "").replace("T", " ").slice(0, 16);
      html += esDisp
        ? `<tr><td>${fh}</td><td>${esc(dt.ip)}</td><td>${esc(ev.canal)}</td><td>${esc(dt.tipo_dispositivo || "")}</td></tr>`
        : `<tr><td>${fh}</td><td class="num">${clp(ev.monto)}</td><td>${esc(ev.canal)}</td><td>${esc(dt.banco_destino && dt.banco_destino !== "PROPIO" ? dt.banco_destino : dt.device_id || dt.mcc || "")}</td></tr>`;
    }
    cont.className = ""; cont.innerHTML = html + "</tbody></table></div>";
  } catch (err) { const c = $("#eventos"); if (c) c.textContent = "No se pudo cargar: " + err.message; }
}

function svgSerie(serie, campo) {
  if (!serie.length) return "";
  const W = 320, H = 70, max = Math.max(...serie.map((s) => s[campo] || 0)) || 1;
  const t0 = new Date(serie[0].fecha).getTime(), t1 = new Date(serie[serie.length - 1].fecha).getTime();
  const span = Math.max(1, t1 - t0), bw = Math.max(2, Math.min(10, (W - 10) / Math.max(1, serie.length) - 1));
  const bars = serie.map((s) => {
    const x = 4 + ((new Date(s.fecha).getTime() - t0) / span) * (W - 8 - bw), h = Math.max(1.5, ((s[campo] || 0) / max) * (H - 18));
    return `<rect x="${x.toFixed(1)}" y="${(H - 12 - h).toFixed(1)}" width="${bw}" height="${h.toFixed(1)}" fill="#2563eb" rx="1"><title>${s.fecha}: ${campo === "n" ? s.n : clp(s.monto)}</title></rect>`;
  }).join("");
  return `<svg class="serie" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">${bars}
    <text x="2" y="${H - 1}" font-size="9" fill="#6b7280">${serie[0].fecha}</text>
    <text x="${W - 2}" y="${H - 1}" font-size="9" fill="#6b7280" text-anchor="end">${serie[serie.length - 1].fecha}</text>
    <text x="${W - 2}" y="9" font-size="9" fill="#6b7280" text-anchor="end">máx ${campo === "n" ? max : clpCorto(max)}</text></svg>`;
}

// ------------------------------------------------------------------ consulta
function leerPedido(ids, extra = {}) {
  const tipos = [...document.querySelectorAll("#tipos input:checked")].map((i) => i.value);
  const v = (id) => ($(id).value === "" ? null : Number($(id).value));
  return { ids, saltos: ESTADO.saltos, desde: $("#desde").value, hasta: $("#hasta").value, tipos,
           expandir_comercios: $("#expandir_comercios").checked, hub_grado: v("#hub_grado"), max_nodos: v("#max_nodos"),
           max_vecinos: v("#max_vecinos"), max_comercios: v("#max_comercios"), monto_min: v("#monto_min") || 0, ...extra };
}

function setCargando(on) { $("#cargando").style.display = on ? "flex" : "none"; $("#btn-buscar").disabled = on; }
function setEstado(html) { $("#estado").innerHTML = html; }

async function consultar(e) {
  e?.preventDefault();
  const ids = $("#ids").value.trim();
  if (!ids) { setEstado(`<span class="err">Ingresa al menos un RUT o ID.</span>`); return; }
  const p = leerPedido(ids);
  if (!p.tipos.length) { setEstado(`<span class="err">Selecciona al menos un tipo de relación.</span>`); return; }
  setCargando(true); setEstado(""); tip.style.display = "none";
  try {
    const r = await api("/api/red", p);
    ESTADO.ultimoPedido = p;
    cy.elements().remove();
    cy.add(prepararElementos(r));
    aplicarEtiquetas(); aplicarScoreMin(); aplicarMarcas(); aplicarPatrones();
    $("#vacio").style.display = cy.nodes().length ? "none" : "flex";
    correrLayout($("#layout").value, false);
    reportar(r.stats);
    limpiarDetalle();
    const sem = cy.nodes("[?semilla]");
    if (sem.length === 1) mostrarNodo(sem[0]);
  } catch (err) { setEstado(`<span class="err">${esc(err.message)}</span>`); }
  finally { setCargando(false); }
}

async function expandir(id) {
  if (!ESTADO.ultimoPedido) return;
  const p = { ...ESTADO.ultimoPedido, ids: id, saltos: 1, contexto_ids: cy.nodes().map((n) => n.id()).slice(0, 1400) };
  setCargando(true);
  try {
    const r = await api("/api/red", p);
    const nuevos = prepararElementos(r).filter((el) => !cy.getElementById(el.data.id).length);
    const origen = cy.getElementById(id).position();
    const salto0 = cy.getElementById(id).data("salto") || 0;
    nuevos.forEach((el) => {
      if (!el.data.source) {
        el.position = { x: origen.x + (Math.random() - 0.5) * 160, y: origen.y + (Math.random() - 0.5) * 160 };
        el.data.semilla = false; el.data.salto = salto0 + 1;
      }
    });
    cy.getElementById(id).data("no_expandido", false);
    const added = cy.add(nuevos);
    // recalcular etiquetas/anchos de forma consistente
    const todas = { nodes: cy.nodes().map((n) => ({ data: n.data() })), edges: cy.edges().map((x) => ({ data: x.data() })) };
    prepararElementos(todas);
    cy.style().update();
    aplicarEtiquetas(); aplicarScoreMin(); aplicarMarcas(); aplicarPatrones();
    const nN = added.nodes().length, nE = added.edges().length;
    if (nN) cy.layout({ name: "cose", animate: "end", animationDuration: 400, randomize: false, fit: false, numIter: 600,
                        nodeRepulsion: () => 9000, idealEdgeLength: () => 90 }).run();
    setEstado(`Expandido <b>${esc(id)}</b>: +${nN} nodos, +${nE} relaciones.`);
    actualizarStats(r.stats);
  } catch (err) { setEstado(`<span class="err">${esc(err.message)}</span>`); }
  finally { setCargando(false); }
}

function reportar(st) {
  const msgs = [];
  if (st.no_encontrados.length) msgs.push(`<span class="warn">No encontrados: ${st.no_encontrados.map(esc).join(", ")}</span>`);
  if (st.truncado) msgs.push(`<span class="warn">Se alcanzó el máximo de ${st.max_nodos} nodos: la red está recortada. Reduce saltos, el periodo o los tipos de relación.</span>`);
  if (st.no_expandidos.length) msgs.push(`<span class="muted">${st.no_expandidos.length} hub(s) mostrados sin expandir (doble clic para expandir).</span>`);
  setEstado(msgs.join("<br>"));
  actualizarStats(st);
}
function actualizarStats(st) {
  const el = $("#stats");
  el.style.display = cy.elements().length ? "block" : "none";
  el.innerHTML = `${num(cy.nodes().length)} nodos · ${num(cy.edges().length)} relaciones` + (st ? ` · ${st.consultas_sql} consultas · ${num(st.ms)} ms` : "");
}

// ------------------------------------------------------------------ controles
function aplicarEtiquetas() {
  cy.nodes().toggleClass("sin-etiqueta", !$("#chk-labels").checked);
  const montos = $("#chk-montos").checked;
  cy.edges().forEach((e) => e.data("_etq", montos ? e.data("_monto") : ""));
}
// Marcar: destaca una lista de RUT/IDs dentro de la red visible (no consulta ni expande)
function normalizarId(t) {
  t = t.trim().toUpperCase();
  const m = t.match(/^(\d{1,3}(?:\.?\d{3}){1,2})-?([\dK])$/);
  return m ? `${m[1].replaceAll(".", "")}-${m[2]}` : t;
}
function aplicarMarcas() {
  const ids = [...new Set(($("#marcar").value || "").split(/[\s,;]+/).filter(Boolean).map(normalizarId))];
  cy.nodes().removeClass("marcado");
  if (!ids.length) { $("#marcar-res").textContent = ""; return; }
  const encontrados = ids.filter((id) => cy.getElementById(id).length);
  encontrados.forEach((id) => cy.getElementById(id).addClass("marcado"));
  const faltan = ids.length - encontrados.length;
  $("#marcar-res").innerHTML = `<b>${encontrados.length}</b> de ${ids.length} están en la red visible` +
    (faltan ? ` · ${faltan} no aparecen (amplía saltos o periodo, o úsalos como semilla)` : "");
}

function aplicarPatrones() {
  const on = $("#chk-patrones").checked;
  cy.nodes().forEach((n) => n.toggleClass("en-patron", on && (n.data("patrones") || []).length > 0));
}
function aplicarColorPor() {
  ESTADO.colorPor = $("#color-por").value;
  const campo = ESTADO.colorPor === "periodo" ? "score_periodo" : "score_riesgo";
  cy.nodes().forEach((n) => n.data("_score", n.data(campo) ?? 0));
  cy.style().update(); aplicarScoreMin();
}
function abrirHallazgo(id) {
  const h = (ESTADO.meta?.patrones || []).find((x) => x.id_hallazgo === id);
  if (!h) return;
  $("#patron").value = id;
  $("#patron").dispatchEvent(new Event("change"));
  $("#form").requestSubmit();
}

function aplicarScoreMin() {
  const m = Number($("#score-min").value);
  $("#score-val").textContent = m;
  cy.nodes().forEach((n) => n.toggleClass("bajo-score", m > 0 && (n.data("_score") || 0) < m && !n.data("semilla")));
  cy.edges().forEach((e) => e.toggleClass("bajo-score", e.source().hasClass("bajo-score") || e.target().hasClass("bajo-score")));
}
function descargar(nombre, contenido, tipo) {
  const a = document.createElement("a");
  a.href = typeof contenido === "string" && contenido.startsWith("data:") ? contenido : URL.createObjectURL(new Blob([contenido], { type: tipo }));
  a.download = nombre; a.click();
}
function csv(filas, cols) {
  const q = (v) => (v == null ? "" : typeof v === "object" ? `"${JSON.stringify(v).replaceAll('"', '""')}"` : /[",;\n]/.test(String(v)) ? `"${String(v).replaceAll('"', '""')}"` : v);
  return "\ufeff" + cols.join(";") + "\n" + filas.map((f) => cols.map((c) => q(f[c])).join(";")).join("\n");
}

function iniciarControles(meta) {
  // saltos
  const seg = $("#saltos");
  for (let i = 1; i <= meta.limites.max_saltos; i++) {
    const b = document.createElement("button"); b.type = "button"; b.textContent = i;
    if (i === ESTADO.saltos) b.classList.add("on");
    b.onclick = () => { ESTADO.saltos = i; seg.querySelectorAll("button").forEach((x) => x.classList.toggle("on", x === b)); };
    seg.appendChild(b);
  }
  // fechas
  const fmax = meta.fecha_max, fmin = meta.fecha_min;
  $("#desde").min = $("#hasta").min = fmin; $("#desde").max = $("#hasta").max = fmax;
  const rango = (dias) => {
    $("#hasta").value = fmax;
    $("#desde").value = dias ? iso(new Date(new Date(fmax).getTime() - (dias - 1) * 864e5)) : fmin;
    document.querySelectorAll("#rapidos button").forEach((b) => b.style.fontWeight = Number(b.dataset.dias) === dias ? "700" : "400");
  };
  document.querySelectorAll("#rapidos button").forEach((b) => (b.onclick = () => rango(Number(b.dataset.dias))));
  rango(0);
  // tipos
  const tipos = meta.tipos_arista || {};
  const cont = $("#tipos");
  Object.keys(TIPO_ARISTA_DEF).forEach((k) => {
    const def = TIPO_ARISTA_DEF[k];
    if (tipos[k]?.color) def.color = tipos[k].color;
    const lbl = document.createElement("label"); lbl.className = "tipo";
    lbl.innerHTML = `<input type="checkbox" value="${k}" checked><span class="sw ${def.linea === "dashed" ? "dash" : def.linea === "dotted" ? "dot" : ""}" style="border-color:${def.color}"></span>${def.nombre}`;
    cont.appendChild(lbl);
  });
  // leyenda
  $("#leyenda").innerHTML = Object.entries(TIPO_NODO).filter(([k]) => k !== "DESCONOCIDO").map(([, t]) => {
    const r = t.forma === "ellipse" ? "50%" : t.forma === "round-rectangle" ? "3px" : "0";
    const rot = t.forma === "diamond" ? "transform:rotate(45deg) scale(.8);" : "";
    const clip = t.forma === "hexagon" ? "clip-path:polygon(25% 0,75% 0,100% 50%,75% 100%,25% 100%,0 50%);border:0;" : "";
    return `<div class="it"><span class="shape" style="background:${t.fondo};border-color:${t.borde};border-radius:${r};${rot}${clip}${clip ? "background:" + t.borde : ""}"></span>${t.nombre}</div>`;
  }).join("") + `<div class="it"><span class="shape" style="border:3px solid #dc2626;border-radius:50%"></span>Score ≥ 60</div>
                 <div class="it"><span class="shape" style="border:3px solid #f59e0b;border-radius:50%"></span>Score 30–59</div>
                 <div class="it"><span class="shape" style="border:0;border-radius:50%;background:#bfdbfe;box-shadow:0 0 0 3px #93c5fd"></span>RUT buscado</div>
                 <div class="it"><span class="shape" style="border:0;border-radius:50%;background:#fde68a;box-shadow:0 0 0 3px #facc15"></span>RUT marcado</div>
                 <div class="it"><span class="shape" style="border:0;border-radius:50%;background:#e9d5ff;box-shadow:0 0 0 3px #c084fc"></span>En patrón detectado</div>`;
  // avanzados
  $("#max_nodos").value = meta.limites.max_nodos; $("#max_nodos").max = meta.limites.max_nodos_tope;
  $("#max_vecinos").value = meta.limites.max_vecinos; $("#hub_grado").value = meta.limites.hub_grado;
  $("#max_comercios").value = meta.limites.max_comercios;
  // casos demo
  const sel = $("#caso");
  (meta.casos_demo || []).forEach((c) => { const o = document.createElement("option"); o.value = c.caso; o.textContent = `${c.tipo} · ${c.titulo}`; sel.appendChild(o); });
  sel.onchange = () => {
    $("#patron").value = ""; $("#patron-desc").textContent = "";
    const c = (meta.casos_demo || []).find((x) => x.caso === sel.value);
    $("#caso-desc").textContent = c ? c.descripcion : "";
    if (!c) return;
    $("#ids").value = c.semillas.split(",").join("\n");
    if (c.tipos_sugeridos) {
      const t = c.tipos_sugeridos.split(",");
      document.querySelectorAll("#tipos input").forEach((i) => (i.checked = t.includes(i.value)));
    }
    if (c.saltos_sugeridos) $("#saltos").children[Math.min(c.saltos_sugeridos, meta.limites.max_saltos) - 1].click();
    $("#desde").value = c.desde_sugerido || meta.fecha_min;
    $("#hasta").value = c.hasta_sugerido || meta.fecha_max;
  };
  // patrones detectados
  const selP = $("#patron");
  const grupos = {};
  (meta.patrones || []).forEach((h) => { (grupos[h.patron] = grupos[h.patron] || []).push(h); });
  Object.entries(grupos).forEach(([cod, hs]) => {
    const og = document.createElement("optgroup"); og.label = `${hs[0].tipo} · ${hs[0].titulo} (${hs.length})`;
    hs.forEach((h) => { const o = document.createElement("option"); o.value = h.id_hallazgo;
      o.textContent = `${h.nodo_principal} · ${h.n_nodos} nodos${h.monto ? " · " + clpCorto(h.monto) : ""}`; og.appendChild(o); });
    selP.appendChild(og);
  });
  $("#n-patrones").textContent = (meta.patrones || []).length ? `(${meta.patrones.length})` : "(ninguno)";
  selP.onchange = () => {
    $("#caso").value = ""; $("#caso-desc").textContent = "";
    const h = (meta.patrones || []).find((x) => x.id_hallazgo === selP.value);
    $("#patron-desc").textContent = h ? h.descripcion : "";
    if (!h) return;
    $("#ids").value = h.nodo_principal;
    const nodos = Array.isArray(h.nodos) ? h.nodos : (() => { try { return JSON.parse(h.nodos || "[]"); } catch (_) { return []; } })();
    $("#marcar").value = nodos.join("\n");
    document.querySelectorAll("#tipos input").forEach((i) => (i.checked = true));
    $("#saltos").children[0].click();
    $("#desde").value = h.fecha_desde || meta.fecha_min;
    $("#hasta").value = h.fecha_hasta || meta.fecha_max;
    $("#chk-patrones").checked = true;
  };
  // toolbar
  $("#color-por").onchange = aplicarColorPor;
  $("#chk-patrones").onchange = aplicarPatrones;
  $("#layout").onchange = () => correrLayout($("#layout").value);
  $("#btn-fit").onclick = () => cy.fit(undefined, 40);
  $("#chk-labels").onchange = aplicarEtiquetas;
  $("#chk-montos").onchange = aplicarEtiquetas;
  $("#score-min").oninput = aplicarScoreMin;
  $("#btn-marcar").onclick = aplicarMarcas;
  $("#btn-desmarcar").onclick = () => { $("#marcar").value = ""; aplicarMarcas(); };
  $("#btn-png").onclick = () => cy.elements().length && descargar("red.png", cy.png({ full: true, scale: 2, bg: "#ffffff" }));
  $("#btn-csv").onclick = () => {
    if (!cy.elements().length) return;
    const nodos = cy.nodes().map((n) => ({ ...n.data(), marcado: n.hasClass("marcado"),
      patrones_txt: (n.data("patrones") || []).map((p) => p.patron).join(" | ") }));
    const colsN = ["id", "node_type", "label", "score_riesgo", "motivos_riesgo", "score_periodo", "motivos_periodo", "patrones_txt", "salto", "semilla", "marcado", "es_cliente", "segmento", "es_pep",
                   "trf_in_n", "trf_in_monto", "trf_out_n", "trf_out_monto", "n_dispositivos", "dispositivo_n_ruts", "comunidad", "sub_grado", "sub_intermediacion"];
    descargar("nodos.csv", csv(nodos, colsN), "text/csv");
    const ar = cy.edges().map((e) => e.data());
    setTimeout(() => descargar("relaciones.csv", csv(ar, ["source", "target", "edge_type", "subtipo", "n_ops", "monto_total", "monto_max", "fecha_desde", "fecha_hasta", "attrs"]), "text/csv"), 300);
  };
  // buscador por nombre
  let t = null;
  const sug = $("#sugerencias");
  $("#q").addEventListener("input", (ev) => {
    clearTimeout(t);
    const q = ev.target.value.trim();
    if (q.length < 3) { sug.style.display = "none"; return; }
    t = setTimeout(async () => {
      try {
        const r = await api("/api/buscar?q=" + encodeURIComponent(q));
        sug.innerHTML = r.map((x) => `<div data-id="${esc(x.node_id)}"><span>${esc(x.label)}<br><small class="muted">${esc(x.node_id)} · ${esc(x.node_type)}</small></span><b style="color:${colorScore(x.score_riesgo)}">${x.score_riesgo ?? ""}</b></div>`).join("") || `<div class="muted">Sin resultados</div>`;
        sug.style.display = "block";
        sug.querySelectorAll("div[data-id]").forEach((d) => (d.onclick = () => {
          const ids = $("#ids").value.trim();
          $("#ids").value = ids ? ids + "\n" + d.dataset.id : d.dataset.id;
          sug.style.display = "none"; $("#q").value = "";
        }));
      } catch (_) { sug.style.display = "none"; }
    }, 250);
  });
  document.addEventListener("click", (ev) => { if (!ev.target.closest(".buscador")) sug.style.display = "none"; });
  $("#form").addEventListener("submit", consultar);
}

// el lienzo empieza bajo la barra de herramientas, aunque esta ocupe dos lineas
function ajustarLienzo() {
  const alto = $(".toolbar").offsetHeight + 20;
  if ($("#cy").style.top !== alto + "px") { $("#cy").style.top = alto + "px"; cy.resize(); }
}
window.addEventListener("resize", ajustarLienzo);

// ------------------------------------------------------------------ inicio
(async () => {
  try {
    const meta = await api("/api/meta");
    ESTADO.meta = meta;
    $("#badge-backend").textContent = meta.backend === "local" ? "Modo local" : `Databricks · auth ${meta.auth}`;
    $("#usuario").textContent = meta.usuario || "";
    iniciarControles(meta);
    ajustarLienzo();
  } catch (err) {
    setEstado(`<span class="err">No se pudo iniciar: ${esc(err.message)}</span>`);
  }
})();
})();
