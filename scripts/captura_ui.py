"""Prueba de humo visual de la app local: recorre los casos demo y guarda capturas.
Uso: python scripts/captura_ui.py [url] [carpeta_salida]   (requiere playwright + Chrome)"""
import sys
from playwright.sync_api import sync_playwright

URL = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
OUT = sys.argv[2] if len(sys.argv) > 2 else "/tmp"
CASOS = ["RED_MULAS", "DISPOSITIVO_COMPARTIDO", "EMPRESAS_PAPEL", "PITUFEO"]

with sync_playwright() as p:
    b = p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
    pg = b.new_page(viewport={"width": 1600, "height": 900})
    errores = []
    pg.on("console", lambda m: m.type == "error" and errores.append(m.text))
    pg.on("pageerror", lambda e: errores.append(str(e)))
    pg.goto(URL)
    pg.wait_for_selector("#caso option:nth-child(2)", state="attached")
    caja = pg.locator("#cy").bounding_box()
    for caso in CASOS:
        pg.select_option("#caso", caso)
        pg.click("#btn-buscar")
        pg.wait_for_function("!document.querySelector('#btn-buscar').disabled && document.querySelector('#stats').innerText.includes('nodos')")
        pg.wait_for_timeout(1800)
        print(caso, pg.inner_text("#stats"), "|", pg.inner_text("#estado").replace("\n", " "))
        pg.screenshot(path=f"{OUT}/ui_{caso}.png")
        p_ = pg.evaluate("() => grafoCy.nodes().not('[?semilla]').max(n => n.data('score_riesgo')).ele.renderedPosition()")
        pg.mouse.move(caja["x"] + p_["x"], caja["y"] + p_["y"])
        pg.wait_for_timeout(400)
        pg.screenshot(path=f"{OUT}/ui_{caso}_hover.png")
        pg.mouse.move(5, 5)
    print("errores consola:", errores)
    b.close()
