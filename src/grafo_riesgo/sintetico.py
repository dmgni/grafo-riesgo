"""
Generador de datos sinteticos para la PoC del multigrafo de riesgo (PLA / fraude).

Produce DataFrames de pandas que imitan las tablas fuente de un banco:
    clientes, comercios, transferencias, compras_tarjeta, relaciones_societarias,
    relaciones_familiares, sesiones_dispositivo, alertas, casos_demo

Ademas del "ruido" normal (sueldos, transferencias entre conocidos, compras,
logins), se plantan cuatro patrones conocidos para la demo:
    1. RED_MULAS              fraude por estafa: victimas -> mulas -> colectores -> externo
    2. DISPOSITIVO_COMPARTIDO identidad sintetica / bust-out: 1 dispositivo, muchos RUT
    3. EMPRESAS_PAPEL         PLA: sociedades circulares ligadas a un PEP
    4. PITUFEO                PLA: muchas transferencias bajo umbral hacia un colector

Todo es ficticio. Los RUT tienen digito verificador valido pero son aleatorios.
Solo depende de numpy y pandas para poder ejecutarse en cualquier lado.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------

def dv_rut(numero: int) -> str:
    """Digito verificador modulo 11."""
    s, m = 0, 2
    for d in reversed(str(numero)):
        s += int(d) * m
        m = 2 if m == 7 else m + 1
    r = 11 - (s % 11)
    return "0" if r == 11 else "K" if r == 10 else str(r)


def fmt_rut(numero: int) -> str:
    return f"{numero}-{dv_rut(numero)}"


NOMBRES = ["Juan", "Maria", "Jose", "Ana", "Luis", "Carmen", "Carlos", "Francisca", "Jorge", "Camila",
           "Pedro", "Valentina", "Diego", "Javiera", "Felipe", "Constanza", "Cristian", "Daniela", "Matias",
           "Catalina", "Sebastian", "Fernanda", "Nicolas", "Paula", "Rodrigo", "Isidora", "Ignacio",
           "Antonia", "Tomas", "Josefa", "Andres", "Macarena", "Pablo", "Barbara", "Alejandro", "Carolina",
           "Benjamin", "Trinidad", "Vicente", "Sofia"]
APELLIDOS = ["Gonzalez", "Munoz", "Rojas", "Diaz", "Perez", "Soto", "Contreras", "Silva", "Martinez",
             "Sepulveda", "Morales", "Rodriguez", "Lopez", "Fuentes", "Hernandez", "Torres", "Araya",
             "Flores", "Espinoza", "Valenzuela", "Castillo", "Tapia", "Reyes", "Gutierrez", "Castro",
             "Pizarro", "Alvarez", "Vasquez", "Sanchez", "Fernandez", "Ramirez", "Carrasco", "Gomez",
             "Cortes", "Herrera", "Nunez", "Jara", "Vergara", "Rivera", "Figueroa", "Riquelme", "Garcia",
             "Miranda", "Bravo", "Vera", "Molina", "Vega", "Campos", "Sandoval", "Orellana"]
COMUNAS = [("Santiago", "RM"), ("Providencia", "RM"), ("Las Condes", "RM"), ("Nunoa", "RM"),
           ("Maipu", "RM"), ("Puente Alto", "RM"), ("La Florida", "RM"), ("Talagante", "RM"),
           ("Penalolen", "RM"), ("Estacion Central", "RM"), ("Vina del Mar", "V"), ("Valparaiso", "V"),
           ("Concepcion", "VIII"), ("Temuco", "IX"), ("Antofagasta", "II"), ("La Serena", "IV"),
           ("Rancagua", "VI"), ("Puerto Montt", "X")]
GIROS = ["Inversiones", "Comercializadora", "Servicios", "Constructora", "Transportes", "Importadora",
         "Asesorias", "Inmobiliaria", "Agricola", "Distribuidora"]
SUFIJOS = ["SpA", "Ltda", "S.A.", "EIRL"]
BANCOS_EXTERNOS = ["Banco A", "Banco B", "Banco C", "Banco D", "Cooperativa E"]

RUBROS = [  # rubro, mcc, peso_popularidad, monto_medio_clp, riesgo
    ("Supermercado", "5411", 30, 35_000, "bajo"),
    ("Combustible", "5541", 14, 30_000, "bajo"),
    ("Farmacia", "5912", 10, 15_000, "bajo"),
    ("Restaurant", "5812", 12, 22_000, "bajo"),
    ("Retail vestuario", "5651", 8, 45_000, "bajo"),
    ("Transporte/apps", "4121", 10, 8_000, "bajo"),
    ("Streaming/digital", "5815", 6, 9_000, "bajo"),
    ("Hogar y construccion", "5200", 5, 80_000, "bajo"),
    ("Electronica", "5732", 3, 350_000, "medio"),
    ("Joyeria", "5944", 1, 600_000, "medio"),
    ("Casa de cambio / cripto", "6051", 0.5, 900_000, "alto"),
    ("Apuestas online", "7995", 0.5, 120_000, "alto"),
]


@dataclass
class ConfigSintetico:
    n_personas: int = 6000
    n_no_clientes: int = 1500
    n_empresas: int = 600
    n_comercios: int = 250
    fecha_inicio: str = "2026-01-01"
    fecha_fin: str = "2026-11-30"
    umbral_pitufeo: int = 5_000_000
    semilla: int = 42


# ---------------------------------------------------------------------------
# Generador
# ---------------------------------------------------------------------------

class GeneradorSintetico:
    def __init__(self, cfg: ConfigSintetico | None = None):
        self.cfg = cfg or ConfigSintetico()
        self.rng = np.random.default_rng(self.cfg.semilla)
        self.t0 = datetime.fromisoformat(self.cfg.fecha_inicio)
        self.t1 = datetime.fromisoformat(self.cfg.fecha_fin) + timedelta(hours=23, minutes=59)
        self._ruts_usados: set[int] = set()
        self._dev_seq = 0
        self._trx_seq = 0
        # acumuladores
        self.clientes: list[dict] = []
        self.transferencias: list[dict] = []
        self.compras: list[dict] = []
        self.societarias: list[dict] = []
        self.familiares: list[dict] = []
        self.sesiones: list[dict] = []
        self.alertas: list[dict] = []
        self.casos: list[dict] = []
        self.dispositivos_de: dict[str, list[str]] = {}

    # ---------------- helpers ----------------
    def _nuevo_rut(self, lo: int, hi: int) -> str:
        while True:
            n = int(self.rng.integers(lo, hi))
            if n not in self._ruts_usados:
                self._ruts_usados.add(n)
                return fmt_rut(n)

    def _nombre(self) -> str:
        r = self.rng
        return f"{r.choice(NOMBRES)} {r.choice(APELLIDOS)} {r.choice(APELLIDOS)}"

    def _fecha_rand(self, a: datetime | None = None, b: datetime | None = None) -> datetime:
        a, b = a or self.t0, b or self.t1
        return a + timedelta(seconds=int(self.rng.integers(0, max(1, int((b - a).total_seconds())))))

    def _trx_id(self, pref: str) -> str:
        self._trx_seq += 1
        return f"{pref}{self._trx_seq:09d}"

    def _nuevo_dispositivo(self) -> str:
        self._dev_seq += 1
        return f"DEV-{self._dev_seq:06d}"

    def _ip(self) -> str:
        r = self.rng
        return f"{r.choice([190, 191, 200, 186, 181])}.{r.integers(0, 255)}.{r.integers(0, 255)}.{r.integers(1, 254)}"

    def _trf(self, ts, origen, destino, monto, canal="APP", banco_destino="PROPIO", device=None):
        if device is None:
            devs = self.dispositivos_de.get(origen)
            device = self.rng.choice(devs) if devs and canal in ("APP", "WEB") else None
        self.transferencias.append(dict(
            trx_id=self._trx_id("T"), fecha_hora=ts, rut_origen=origen, rut_destino=destino,
            monto=int(round(monto)), canal=canal, banco_destino=banco_destino, device_id=device))

    def _compra(self, ts, rut, tipo, comercio, monto, pais="CL"):
        self.compras.append(dict(
            trx_id=self._trx_id("C"), fecha_hora=ts, rut=rut, tipo_tarjeta=tipo,
            comercio_id=comercio["comercio_id"], mcc=comercio["mcc"], monto=int(round(monto)), pais=pais))

    def _sesion(self, ts, rut, device, ip=None, canal="APP", tipo="Movil", so="Android"):
        self.sesiones.append(dict(
            sesion_id=self._trx_id("S"), fecha_hora=ts, rut=rut, device_id=device,
            ip=ip or self._ip(), canal=canal, tipo_dispositivo=tipo, sistema_operativo=so))

    def _cliente(self, **kw) -> dict:
        base = dict(rut=None, tipo_persona="NATURAL", nombre=None, es_cliente=True, fecha_nacimiento=None,
                    fecha_alta=None, segmento=None, comuna=None, region=None, actividad=None,
                    renta_estimada=None, es_pep=False, en_lista_restrictiva=False, tiene_tc=False,
                    tiene_td=False, empleador=None)
        base.update(kw)
        self.clientes.append(base)
        return base

    def _persona(self, edad=None, alta=None, segmento=None, renta=None, **kw) -> dict:
        r = self.rng
        edad = edad if edad is not None else int(np.clip(r.normal(42, 14), 18, 88))
        comuna, region = COMUNAS[int(r.integers(len(COMUNAS)))]
        alta = alta or (datetime(2005, 1, 1) + timedelta(days=int(r.integers(0, 365 * 21))))
        renta = renta if renta is not None else int(np.clip(r.lognormal(13.6, 0.6), 400_000, 25_000_000))
        segmento = segmento or ("Preferente" if renta > 3_000_000 else "Joven" if edad < 26 else "Masivo")
        return self._cliente(
            rut=self._nuevo_rut(5_000_000, 26_000_000), nombre=self._nombre(),
            fecha_nacimiento=(datetime(2026, 6, 30) - timedelta(days=365 * edad + int(r.integers(0, 365)))).date(),
            fecha_alta=alta.date(), segmento=segmento, comuna=comuna, region=region,
            renta_estimada=renta, tiene_tc=bool(r.random() < 0.6), tiene_td=bool(r.random() < 0.9), **kw)

    def _empresa(self, constitucion=None, giro=None, **kw) -> dict:
        r = self.rng
        comuna, region = COMUNAS[int(r.integers(len(COMUNAS)))]
        giro = giro or str(r.choice(GIROS))
        constitucion = constitucion or (datetime(1990, 1, 1) + timedelta(days=int(r.integers(0, 365 * 36))))
        return self._cliente(
            rut=self._nuevo_rut(76_000_000, 78_000_000), tipo_persona="JURIDICA",
            nombre=f"{giro} {r.choice(APELLIDOS)} {r.choice(SUFIJOS)}", fecha_nacimiento=constitucion.date(),
            fecha_alta=max(constitucion, datetime(2000, 1, 1)).date(), segmento="Empresas", comuna=comuna,
            region=region, actividad=giro, renta_estimada=None, tiene_td=True, **kw)

    def _dispositivos(self, rut, n=None):
        n = n or int(self.rng.choice([1, 1, 2, 2, 3]))
        devs = [self._nuevo_dispositivo() for _ in range(n)]
        self.dispositivos_de.setdefault(rut, []).extend(devs)
        return devs

    # ---------------- poblacion base ----------------
    def _poblacion(self):
        r, cfg = self.rng, self.cfg
        self.personas = [self._persona() for _ in range(cfg.n_personas)]
        self.no_clientes = []
        for _ in range(cfg.n_no_clientes):
            self.no_clientes.append(self._cliente(
                rut=self._nuevo_rut(5_000_000, 26_000_000), nombre=self._nombre(), es_cliente=False,
                segmento="No cliente"))
        self.empresas = [self._empresa() for _ in range(cfg.n_empresas)]
        # comercios
        pesos = np.array([x[2] for x in RUBROS], dtype=float)
        rub_idx = r.choice(len(RUBROS), size=cfg.n_comercios, p=pesos / pesos.sum())
        self.comercios = []
        for i, k in enumerate(rub_idx):
            rubro, mcc, _, monto, riesgo = RUBROS[k]
            comuna, region = COMUNAS[int(r.integers(len(COMUNAS)))]
            self.comercios.append(dict(
                comercio_id=f"COM-{i + 1:05d}", nombre=f"{rubro.split('/')[0].strip()} {r.choice(APELLIDOS)}",
                rubro=rubro, mcc=mcc, riesgo_rubro=riesgo, comuna=comuna, region=region,
                monto_medio=monto, popularidad=float(r.pareto(1.2) + 1)))
        for rub in ("Casa de cambio / cripto", "Electronica", "Joyeria", "Apuestas online"):
            if not any(c["rubro"] == rub for c in self.comercios):
                k = [x[0] for x in RUBROS].index(rub)
                rubro, mcc, _, monto, riesgo = RUBROS[k]
                self.comercios.append(dict(
                    comercio_id=f"COM-{len(self.comercios) + 1:05d}", nombre=f"{rubro.split('/')[0].strip()} Express",
                    rubro=rubro, mcc=mcc, riesgo_rubro=riesgo, comuna="Santiago", region="RM",
                    monto_medio=monto, popularidad=1.0))

        # hogares y relaciones familiares
        idx = list(range(len(self.personas)))
        r.shuffle(idx)
        self.hogar_de: dict[str, list[str]] = {}
        i = 0
        while i < len(idx):
            tam = int(r.choice([1, 2, 2, 3, 3, 4, 4, 5]))
            miembros = [self.personas[j] for j in idx[i:i + tam]]
            i += tam
            miembros.sort(key=lambda p: p["fecha_nacimiento"])
            ruts = [m["rut"] for m in miembros]
            for rr in ruts:
                self.hogar_de[rr] = ruts
            padres, hijos = miembros[:2] if len(miembros) >= 2 else miembros[:1], miembros[2:]
            if len(padres) == 2:
                self._familiar(padres[0]["rut"], padres[1]["rut"], "CONYUGE")
            for h in hijos:
                for p in padres:
                    self._familiar(p["rut"], h["rut"], "PADRE_MADRE_HIJO")
            for a in range(len(hijos)):
                for b in range(a + 1, len(hijos)):
                    self._familiar(hijos[a]["rut"], hijos[b]["rut"], "HERMANO")
            # dispositivos: propios + a veces uno compartido del hogar (tablet)
            for m in miembros:
                self._dispositivos(m["rut"])
            if len(miembros) > 1 and r.random() < 0.3:
                d = self._nuevo_dispositivo()
                for m in miembros:
                    self.dispositivos_de[m["rut"]].append(d)

        # sociedades
        for e in self.empresas:
            nsoc = int(r.choice([1, 1, 2, 2, 3]))
            socios = [self.personas[int(k)] for k in r.choice(len(self.personas), nsoc, replace=False)]
            pcts = r.dirichlet(np.ones(nsoc)) * 100
            ini = datetime.combine(e["fecha_nacimiento"], datetime.min.time())
            for s, pct in zip(socios, pcts):
                self._societaria(s["rut"], e["rut"], "SOCIO", round(float(pct), 1), ini, None)
            rep = socios[0] if r.random() < 0.8 else self.personas[int(r.integers(len(self.personas)))]
            self._societaria(rep["rut"], e["rut"], "REPRESENTANTE_LEGAL", None, ini, None)
            self._dispositivos(e["rut"], 1)
        # algunas empresas filiales de otras
        for _ in range(cfg.n_empresas // 15):
            a, b = r.choice(len(self.empresas), 2, replace=False)
            self._societaria(self.empresas[a]["rut"], self.empresas[b]["rut"], "SOCIO",
                             round(float(r.uniform(10, 60)), 1), self._fecha_rand(datetime(2015, 1, 1), self.t0), None)

        # empleo (empresa paga sueldo)
        tam_emp = r.pareto(1.1, len(self.empresas)) + 1
        p_emp = tam_emp / tam_emp.sum()
        for p in self.personas:
            if 22 <= self._edad(p) <= 67 and r.random() < 0.7:
                p["empleador"] = self.empresas[int(r.choice(len(self.empresas), p=p_emp))]["rut"]

        # alertas historicas al azar (ruido)
        for p in r.choice(self.personas, size=int(0.015 * len(self.personas)), replace=False):
            self._alerta(p["rut"], str(r.choice(["FRAUDE", "PLA"])), self._fecha_rand(), "CERRADA_SIN_HALLAZGO")

    def _edad(self, p):
        return 2026 - p["fecha_nacimiento"].year

    def _familiar(self, a, b, parentesco):
        self.familiares.append(dict(rut_1=a, rut_2=b, parentesco=parentesco, fuente="Registro interno"))

    def _societaria(self, socio, empresa, rol, pct, ini, fin):
        self.societarias.append(dict(rut_socio=socio, rut_empresa=empresa, rol=rol, pct_participacion=pct,
                                     fecha_inicio=ini.date(), fecha_fin=fin.date() if fin else None))

    def _alerta(self, rut, tipo, fecha, estado):
        self.alertas.append(dict(alerta_id=f"AL-{len(self.alertas) + 1:06d}", rut=rut, tipo=tipo,
                                 fecha=fecha.date(), estado=estado))

    # ---------------- actividad normal ----------------
    def _meses(self):
        m = datetime(self.t0.year, self.t0.month, 1)
        while m <= self.t1:
            yield m
            m = datetime(m.year + (m.month == 12), m.month % 12 + 1, 1)

    def _actividad_normal(self):
        r = self.rng
        pers = self.personas
        n = len(pers)
        no_cli = {c["rut"] for c in self.no_clientes}
        alta = {c["rut"]: c["fecha_alta"] for c in self.clientes if c.get("fecha_alta")}
        # circulos sociales: familia + contactos al azar (sesgo por comuna)
        por_comuna: dict[str, list[int]] = {}
        for i, p in enumerate(pers):
            por_comuna.setdefault(p["comuna"], []).append(i)
        contactos = {}
        for i, p in enumerate(pers):
            k = int(r.integers(2, 7))
            loc = por_comuna[p["comuna"]]
            cs = [pers[int(j)]["rut"] for j in r.choice(loc, min(k, len(loc)), replace=False)]
            cs += [pers[int(j)]["rut"] for j in r.choice(n, 2, replace=False)]
            if r.random() < 0.25:
                cs.append(self.no_clientes[int(r.integers(len(self.no_clientes)))]["rut"])
            fam = [x for x in self.hogar_de.get(p["rut"], []) if x != p["rut"]]
            contactos[p["rut"]] = list(dict.fromkeys(fam + cs))
        pop = np.array([c["popularidad"] for c in self.comercios])
        p_com = pop / pop.sum()
        bajo = [k for k, c in enumerate(self.comercios) if c["riesgo_rubro"] != "alto"]
        p_bajo = pop[bajo] / pop[bajo].sum()

        for mes in self._meses():
            fin_mes = min(datetime(mes.year + (mes.month == 12), mes.month % 12 + 1, 1) - timedelta(seconds=1), self.t1)
            # sueldos
            for p in pers:
                if p["empleador"]:
                    dia = min(mes + timedelta(days=int(r.integers(26, 30)), hours=int(r.integers(8, 12))), fin_mes)
                    self._trf(dia, p["empleador"], p["rut"], p["renta_estimada"] * r.uniform(0.9, 1.05),
                              canal="NOMINA", device=None)
            # p2p
            for p in pers:
                cs = contactos[p["rut"]]
                for _ in range(r.poisson(1.3)):
                    dst = cs[int(r.integers(len(cs)))]
                    banco = str(r.choice(BANCOS_EXTERNOS)) if dst in no_cli else "PROPIO"
                    self._trf(self._fecha_rand(mes, fin_mes), p["rut"], dst,
                              min(r.lognormal(10.6, 1.0), p["renta_estimada"] * 0.8),
                              canal=str(r.choice(["APP", "APP", "WEB"])), banco_destino=banco)
            # pagos a empresas y b2b
            for e in self.empresas:
                for _ in range(r.poisson(1.5)):
                    dst = self.empresas[int(r.integers(len(self.empresas)))]["rut"]
                    if dst != e["rut"]:
                        self._trf(self._fecha_rand(mes, fin_mes), e["rut"], dst, r.lognormal(14.5, 1.2), canal="WEB")
            # compras
            for p in pers:
                for tipo, tiene, lam in (("TC", p["tiene_tc"], 2.5), ("TD", p["tiene_td"], 3.0)):
                    if not tiene:
                        continue
                    k = r.poisson(lam)
                    if k == 0:
                        continue
                    ks = r.choice(bajo, size=k, p=p_bajo) if r.random() < 0.97 else r.choice(len(self.comercios), size=k, p=p_com)
                    for kk in ks:
                        c = self.comercios[int(kk)]
                        self._compra(self._fecha_rand(mes, fin_mes), p["rut"], tipo, c,
                                     c["monto_medio"] * r.lognormal(0, 0.5))
            # sesiones (logins): solo desde que el RUT es cliente
            for rut, devs in self.dispositivos_de.items():
                if alta.get(rut) and fin_mes.date() < alta[rut]:
                    continue
                for d in devs:
                    for _ in range(r.poisson(2.0)):
                        self._sesion(self._fecha_rand(mes, fin_mes), rut, d,
                                     tipo="Movil" if r.random() < 0.75 else "Desktop",
                                     so=str(r.choice(["Android", "iOS", "Windows", "macOS"])))

    # ---------------- patrones plantados ----------------
    def _caso(self, codigo, titulo, tipo, descripcion, semillas, involucrados, tipos=None, saltos=2,
              desde=None, hasta=None):
        """`tipos`, `saltos`, `desde` y `hasta` son la vista sugerida que la app aplica al elegir el caso."""
        self.casos.append(dict(caso=codigo, titulo=titulo, tipo=tipo, descripcion=descripcion,
                               semillas=",".join(semillas), involucrados=",".join(involucrados),
                               tipos_sugeridos=",".join(tipos or []), saltos_sugeridos=saltos,
                               desde_sugerido=desde, hasta_sugerido=hasta))

    def _plantar_red_mulas(self):
        r = self.rng
        victimas = [p for p in self.personas if self._edad(p) > 55 and p["renta_estimada"] > 900_000][:15]
        mulas = [self._persona(edad=int(r.integers(19, 25)), alta=datetime(2026, 8, int(r.integers(1, 28))),
                               segmento="Joven", renta=int(r.integers(350_000, 550_000))) for _ in range(6)]
        colectores = [self._persona(edad=int(r.integers(23, 32)), alta=datetime(2026, 7, int(r.integers(1, 28))),
                                    renta=500_000) for _ in range(2)]
        externo = self._cliente(rut=self._nuevo_rut(5_000_000, 26_000_000), nombre=self._nombre(),
                                es_cliente=False, segmento="No cliente")
        dev_mulas = [self._nuevo_dispositivo(), self._nuevo_dispositivo()]
        dev_colector = self._nuevo_dispositivo()
        for i, m in enumerate(mulas):
            self.dispositivos_de[m["rut"]] = [dev_mulas[i % 2], self._nuevo_dispositivo()]
            m["tiene_td"] = True
        for c in colectores:
            self.dispositivos_de[c["rut"]] = [dev_colector, dev_mulas[0]]
            c["tiene_td"] = True
        cripto = next(c for c in self.comercios if c["rubro"] == "Casa de cambio / cripto")
        for v in victimas:
            ts = datetime(2026, 10, int(r.integers(5, 26)), int(r.integers(9, 20)), int(r.integers(0, 59)))
            mula = mulas[int(r.integers(len(mulas)))]
            monto = float(r.integers(800_000, 4_000_000))
            ato = r.random() < 0.5  # toma de cuenta: login desde dispositivo del fraude
            if ato:
                self._sesion(ts - timedelta(minutes=int(r.integers(3, 15))), v["rut"], dev_colector,
                             ip="45.83.12.77", tipo="Desktop", so="Windows")
            self._trf(ts, v["rut"], mula["rut"], monto, canal="WEB" if ato else "APP",
                      device=dev_colector if ato else None)
            self._sesion(ts + timedelta(minutes=30), mula["rut"], self.dispositivos_de[mula["rut"]][0])
            col = colectores[int(r.integers(2))]
            ts2 = ts + timedelta(hours=float(r.uniform(0.5, 6)))
            self._trf(ts2, mula["rut"], col["rut"], monto * r.uniform(0.9, 0.97), device=self.dispositivos_de[mula["rut"]][0])
            ts3 = ts2 + timedelta(hours=float(r.uniform(1, 10)))
            if r.random() < 0.6:
                self._trf(ts3, col["rut"], externo["rut"], monto * 0.85, banco_destino="Banco C", device=dev_colector)
            else:
                self._compra(ts3, col["rut"], "TD", cripto, monto * 0.85)
        for v in victimas[:6]:
            self._alerta(v["rut"], "FRAUDE", datetime(2026, 10, 28), "RECLAMO_CLIENTE")
        self._caso("RED_MULAS", "Red de mulas (estafa / toma de cuenta)", "FRAUDE",
                   "Vista desde una cuenta colectora. Victimas mayores transfieren a cuentas nuevas de jovenes "
                   "(mulas) que en horas reenvian a "
                   "dos colectores; estos sacan el dinero a un tercero externo o compran cripto. Mulas y "
                   "colectores comparten dispositivos y en la mitad de los casos la victima tuvo un login desde "
                   "el dispositivo del colector minutos antes (toma de cuenta).",
                   [colectores[0]["rut"]],
                   [x["rut"] for x in victimas + mulas + colectores] + [externo["rut"]],
                   tipos=["TRANSFERENCIA", "DISPOSITIVO", "COMPRA_TD"], saltos=2, desde="2026-10-01")

    def _plantar_dispositivo_compartido(self):
        r = self.rng
        dev = self._nuevo_dispositivo()
        ruts = []
        elec = [c for c in self.comercios if c["rubro"] in ("Electronica", "Joyeria")]
        for i in range(14):
            p = self._persona(edad=int(r.integers(25, 45)), alta=datetime(2026, 6, 1) + timedelta(days=int(r.integers(0, 50))),
                              renta=int(r.integers(1_200_000, 2_200_000)))
            p["tiene_tc"] = True
            self.dispositivos_de[p["rut"]] = [dev]
            ruts.append(p["rut"])
            # comportamiento "dormido" y luego bust-out en noviembre
            for _ in range(int(r.integers(2, 5))):
                c = self.comercios[int(r.integers(len(self.comercios)))]
                self._compra(self._fecha_rand(datetime(2026, 7, 15), datetime(2026, 10, 15)), p["rut"], "TC", c,
                             c["monto_medio"])
            for _ in range(int(r.integers(4, 8))):
                c = elec[int(r.integers(len(elec)))]
                self._compra(self._fecha_rand(datetime(2026, 11, 3), datetime(2026, 11, 9)), p["rut"], "TC", c,
                             float(r.integers(400_000, 1_500_000)))
            for _ in range(int(r.integers(3, 6))):
                self._sesion(self._fecha_rand(datetime.combine(p["fecha_alta"], datetime.min.time()), self.t1), p["rut"], dev,
                             ip="179.60.150.22",
                             tipo="Movil", so="Android")
        for a, b in zip(ruts, ruts[1:]):
            if r.random() < 0.5:
                self._trf(self._fecha_rand(datetime(2026, 8, 1), datetime(2026, 10, 30)), a, b,
                          float(r.integers(100_000, 400_000)), device=dev)
        self._caso("DISPOSITIVO_COMPARTIDO", "Dispositivo compartido por 14 RUT (identidad sintetica)", "FRAUDE",
                   "Un mismo celular se usa para operar 14 clientes con cuentas abiertas entre junio y julio. "
                   "Tras meses de bajo uso, en la primera semana de noviembre todos compran fuerte con TC en "
                   "electronica y joyeria (bust-out).",
                   [dev], ruts + [dev], tipos=["DISPOSITIVO", "COMPRA_TC", "TRANSFERENCIA"], saltos=2,
                   desde="2026-06-01")

    def _plantar_empresas_papel(self):
        r = self.rng
        pep = self._persona(edad=58, renta=6_500_000, segmento="Preferente", es_pep=True)
        conyuge = self._persona(edad=55, renta=900_000)
        hermano = self._persona(edad=61, renta=1_100_000)
        testaferro = self._persona(edad=34, renta=420_000)
        self._familiar(pep["rut"], conyuge["rut"], "CONYUGE")
        self._familiar(pep["rut"], hermano["rut"], "HERMANO")
        A = self._empresa(constitucion=datetime(2024, 3, 12), giro="Inversiones")
        B = self._empresa(constitucion=datetime(2024, 5, 2), giro="Asesorias")
        C = self._empresa(constitucion=datetime(2024, 6, 20), giro="Comercializadora")
        for e in (A, B, C):
            self._dispositivos(e["rut"], 1)
        ini = datetime(2024, 7, 1)
        self._societaria(conyuge["rut"], A["rut"], "SOCIO", 60.0, ini, None)
        self._societaria(hermano["rut"], A["rut"], "SOCIO", 20.0, ini, None)
        self._societaria(C["rut"], A["rut"], "SOCIO", 20.0, ini, None)
        self._societaria(A["rut"], B["rut"], "SOCIO", 99.0, ini, None)
        self._societaria(A["rut"], C["rut"], "SOCIO", 50.0, ini, None)
        self._societaria(B["rut"], C["rut"], "SOCIO", 50.0, ini, None)
        for e in (A, B, C):
            self._societaria(testaferro["rut"], e["rut"], "REPRESENTANTE_LEGAL", None, ini, None)
        # el testaferro opera las 3 empresas desde su celular
        dev_t = self._dispositivos(testaferro["rut"], 1)[0]
        for e in (A, B, C):
            self.dispositivos_de[e["rut"]].append(dev_t)
        externos = [self._cliente(rut=self._nuevo_rut(76_000_000, 78_000_000), tipo_persona="JURIDICA",
                                  nombre=f"Proveedora {r.choice(APELLIDOS)} Ltda", es_cliente=False,
                                  segmento="No cliente") for _ in range(3)]
        for mes in self._meses():
            for ext in externos:
                if r.random() < 0.7:
                    self._trf(self._fecha_rand(mes, mes + timedelta(days=10)), ext["rut"], A["rut"],
                              float(r.integers(40_000_000, 120_000_000)), canal="WEB", banco_destino="PROPIO")
            m = float(r.integers(80_000_000, 200_000_000))
            t = self._fecha_rand(mes + timedelta(days=10), mes + timedelta(days=15))
            self._trf(t, A["rut"], B["rut"], m, canal="WEB", device=dev_t)
            self._trf(t + timedelta(days=2), B["rut"], C["rut"], m * 0.97, canal="WEB", device=dev_t)
            self._trf(t + timedelta(days=4), C["rut"], A["rut"], m * 0.94, canal="WEB", device=dev_t)
            self._trf(t + timedelta(days=6), C["rut"], conyuge["rut"], float(r.integers(5_000_000, 15_000_000)),
                      canal="WEB", device=dev_t)
            self._trf(t + timedelta(days=7), B["rut"], hermano["rut"], float(r.integers(3_000_000, 8_000_000)),
                      canal="WEB", device=dev_t)
        self._alerta(A["rut"], "PLA", datetime(2026, 9, 2), "EN_ANALISIS")
        self._caso("EMPRESAS_PAPEL", "Sociedades circulares ligadas a un PEP", "PLA",
                   "Tres empresas recientes con propiedad circular (A->B->C->A) y el mismo representante legal "
                   "de baja renta. Reciben fondos de terceros externos, los hacen circular entre ellas y "
                   "terminan en la conyuge y el hermano de una persona expuesta politicamente.",
                   [pep["rut"]],
                   [x["rut"] for x in (pep, conyuge, hermano, testaferro, A, B, C)] + [e["rut"] for e in externos],
                   tipos=["TRANSFERENCIA", "SOCIETARIA", "FAMILIAR", "DISPOSITIVO"], saltos=3)

    def _plantar_pitufeo(self):
        r = self.rng
        colector = self._persona(edad=40, renta=800_000)
        hermano = self._persona(edad=37, renta=700_000)
        self._familiar(colector["rut"], hermano["rut"], "HERMANO")
        emp = self._empresa(constitucion=datetime(2026, 8, 10), giro="Importadora")
        self._dispositivos(emp["rut"], 1)
        self._societaria(hermano["rut"], emp["rut"], "SOCIO", 100.0, datetime(2026, 8, 10), None)
        self._societaria(hermano["rut"], emp["rut"], "REPRESENTANTE_LEGAL", None, datetime(2026, 8, 10), None)
        depositantes = list(r.choice(self.personas, 18, replace=False)) + list(r.choice(self.no_clientes, 12, replace=False))
        u = self.cfg.umbral_pitufeo
        total = 0
        for d in depositantes:
            for _ in range(int(r.integers(3, 7))):
                m = float(r.integers(int(u * 0.88), u - 1000))
                total += m
                self._trf(self._fecha_rand(datetime(2026, 9, 1), datetime(2026, 9, 14)), d["rut"], colector["rut"], m,
                          canal="APP" if d["es_cliente"] else "TEF", banco_destino="PROPIO")
        for k in range(6):
            self._trf(datetime(2026, 9, 15 + k * 2, 11, 0), colector["rut"], emp["rut"], total / 6 * 0.98, canal="WEB")
        umbral_txt = "$" + f"{u:,.0f}".replace(",", ".")
        self._caso("PITUFEO", "Fraccionamiento bajo umbral (pitufeo)", "PLA",
                   f"30 personas envian entre 3 y 6 transferencias cada una, justo bajo {umbral_txt}, a un mismo "
                   "colector en dos semanas de septiembre. El colector traspasa el total a una empresa recien "
                   "constituida cuyo unico socio es su hermano.",
                   [colector["rut"]], [colector["rut"], hermano["rut"], emp["rut"]] + [d["rut"] for d in depositantes],
                   tipos=["TRANSFERENCIA", "SOCIETARIA", "FAMILIAR"], saltos=2, desde="2026-09-01", hasta="2026-09-30")

    # ---------------- salida ----------------
    def generar(self) -> dict[str, pd.DataFrame]:
        self._poblacion()
        self._plantar_red_mulas()
        self._plantar_dispositivo_compartido()
        self._plantar_empresas_papel()
        self._plantar_pitufeo()
        self._actividad_normal()
        # algunas listas restrictivas al azar
        for p in self.rng.choice(self.personas, 8, replace=False):
            p["en_lista_restrictiva"] = True

        clientes = pd.DataFrame(self.clientes)
        comercios = pd.DataFrame(self.comercios).drop(columns=["popularidad", "monto_medio"])
        trf = pd.DataFrame(self.transferencias)
        trf = trf[(trf.fecha_hora >= self.t0) & (trf.fecha_hora <= self.t1)].sort_values("fecha_hora")
        com = pd.DataFrame(self.compras)
        com = com[(com.fecha_hora >= self.t0) & (com.fecha_hora <= self.t1)].sort_values("fecha_hora")
        ses = pd.DataFrame(self.sesiones)
        ses = ses[(ses.fecha_hora >= self.t0) & (ses.fecha_hora <= self.t1)].sort_values("fecha_hora")
        return {
            "clientes": clientes,
            "comercios": comercios,
            "transferencias": trf.reset_index(drop=True),
            "compras_tarjeta": com.reset_index(drop=True),
            "relaciones_societarias": pd.DataFrame(self.societarias),
            "relaciones_familiares": pd.DataFrame(self.familiares),
            "sesiones_dispositivo": ses.reset_index(drop=True),
            "alertas": pd.DataFrame(self.alertas),
            "casos_demo": pd.DataFrame(self.casos),
        }


def generar(cfg: ConfigSintetico | None = None) -> dict[str, pd.DataFrame]:
    return GeneradorSintetico(cfg).generar()


if __name__ == "__main__":
    import time
    t = time.time()
    dfs = generar()
    for k, v in dfs.items():
        print(f"{k:28s} {len(v):>9,d}")
    print(f"{time.time() - t:.1f}s")


# Esquemas explicitos (DDL Spark) para crear las tablas sin depender de la inferencia.
ESQUEMAS_DDL = {
    "clientes": "rut string, tipo_persona string, nombre string, es_cliente boolean, fecha_nacimiento date, "
                "fecha_alta date, segmento string, comuna string, region string, actividad string, "
                "renta_estimada double, es_pep boolean, en_lista_restrictiva boolean, tiene_tc boolean, "
                "tiene_td boolean, empleador string",
    "comercios": "comercio_id string, nombre string, rubro string, mcc string, riesgo_rubro string, comuna string, "
                 "region string",
    "transferencias": "trx_id string, fecha_hora timestamp, rut_origen string, rut_destino string, monto long, "
                      "canal string, banco_destino string, device_id string",
    "compras_tarjeta": "trx_id string, fecha_hora timestamp, rut string, tipo_tarjeta string, comercio_id string, "
                       "mcc string, monto long, pais string",
    "relaciones_societarias": "rut_socio string, rut_empresa string, rol string, pct_participacion double, "
                              "fecha_inicio date, fecha_fin date",
    "relaciones_familiares": "rut_1 string, rut_2 string, parentesco string, fuente string",
    "sesiones_dispositivo": "sesion_id string, fecha_hora timestamp, rut string, device_id string, ip string, "
                            "canal string, tipo_dispositivo string, sistema_operativo string",
    "alertas": "alerta_id string, rut string, tipo string, fecha date, estado string",
    "casos_demo": "caso string, titulo string, tipo string, descripcion string, semillas string, involucrados string, "
                  "tipos_sugeridos string, saltos_sugeridos long, desde_sugerido string, hasta_sugerido string",
}


def a_spark(spark, pdf: pd.DataFrame, nombre: str):
    """Convierte un DataFrame del generador a Spark con su esquema explicito (NaN -> NULL)."""
    from datetime import date as _date
    ddl = ESQUEMAS_DDL[nombre]
    tipos = [tuple(c.strip().split(" ")[:2]) for c in ddl.split(",")]
    conv = {
        "timestamp": lambda v: v.to_pydatetime() if hasattr(v, "to_pydatetime") else v,
        "date": lambda v: v.date() if isinstance(v, datetime) or hasattr(v, "to_pydatetime") else v,
        "long": int, "double": float, "boolean": bool, "string": str,
    }
    cols = []
    for col, tipo in tipos:
        f = conv[tipo]
        cols.append([None if (v is None or (not isinstance(v, (str, _date, datetime)) and pd.isna(v))) else f(v)
                     for v in pdf[col].tolist()])
    return spark.createDataFrame(list(zip(*cols)), schema=ddl)
