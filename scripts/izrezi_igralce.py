#!/usr/bin/env python3
"""
izrezi_igralce.py — Fotografije igralcev brez ozadja -> data/izrezi/{uuid}.webp

Stran jih uporabi na Pregledu, v profilu igralca, na kartici Peterka kola in na
2K kartici: igralec stoji na barvi svoje ekipe namesto na steni dvorane.

Izrez naredi macOS (Vision, scripts/izrezi.swift), zato skripta teče samo na
macOS — lokalno ali na GitHubovem računalniku z macOS. Obdela samo fotografije,
ki še nimajo izreza. Izrez, ki ne izgleda kot igralec (premalo ali skoraj vse
slike), se ne shrani; stran takrat pokaže izvirnik.

Izhod: prozoren WebP, obrezan na igralca (spodnji rob ostane), največ 640 px visok.
Uporaba:  python scripts/izrezi_igralce.py
"""
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

from PIL import Image

MAPA = 'data/izrezi'
STANJE = os.path.join(MAPA, '_neuspeli.json')
NAJVEC_VISINA = 640


def fotografije():
    """Vsi UUID-ji fotografij igralcev iz statistike (tudi arhiva) in sestavov."""
    u = set()
    for f in glob.glob('data/liga*_stats*.json'):
        u.update(re.findall(r'"photoUuid":\s*"([0-9a-f-]{36})"', open(f, encoding='utf-8').read()))
    if os.path.exists('data/rosters.json'):
        r = json.load(open('data/rosters.json', encoding='utf-8'))
        for L in r.get('leagues', {}).values():
            for t in L.get('teams', []):
                u.update(p['photo'] for p in t.get('players', []) if p.get('photo'))
    return u


def izvirnik(uuid, cilj):
    """Fotografija iz data/images; če je lokalno ni (delni checkout), iz gita."""
    pot = f'data/images/{uuid}.png'
    if os.path.exists(pot):
        shutil.copy(pot, cilj)
        return True
    b = subprocess.run(['git', 'show', f'HEAD:{pot}'], capture_output=True).stdout
    if len(b) < 200:
        return False
    open(cilj, 'wb').write(b)
    return True


def obdelaj(png, cilj):
    """Obreže na igralca, pomanjša, shrani WebP. Vrne razlog neuspeha ali None."""
    im = Image.open(png).convert('RGBA')
    a = im.getchannel('A')
    delez = sum(a.histogram()[129:]) / (im.size[0] * im.size[1])
    if delez < .12 or delez > .93:
        return f'delez motiva {delez:.0%}'
    l, t, r, b = a.point(lambda v: 255 if v > 8 else 0).getbbox()
    im = im.crop((max(0, l - 4), max(0, t - 4), min(im.size[0], r + 4), b))
    if im.size[1] > NAJVEC_VISINA:
        im = im.resize((round(im.size[0] * NAJVEC_VISINA / im.size[1]), NAJVEC_VISINA), Image.LANCZOS)
    im.save(cilj, 'WEBP', quality=82, method=4)
    return None


def main():
    if sys.platform != 'darwin':
        raise SystemExit('Izrez motiva je del macOS (Vision): skripta teče samo na macOS.')
    os.makedirs(MAPA, exist_ok=True)
    neuspeli = json.load(open(STANJE)) if os.path.exists(STANJE) else {}
    vse = fotografije()
    todo = sorted(u for u in vse if not os.path.exists(f'{MAPA}/{u}.webp') and u not in neuspeli)
    print(f'  fotografij {len(vse)}, že izrezanih {len(vse) - len(todo) - len(neuspeli)}, novih {len(todo)}')
    if not todo:
        return
    with tempfile.TemporaryDirectory() as tmp:
        vh, iz, bin_ = os.path.join(tmp, 'v'), os.path.join(tmp, 'i'), os.path.join(tmp, 'izrezi')
        os.makedirs(vh); os.makedirs(iz)
        for u in todo:
            izvirnik(u, f'{vh}/{u}.png')     # brez izvirnika: poskusi znova ob naslednjem zagonu
        subprocess.run(['swiftc', '-O', 'scripts/izrezi.swift', '-o', bin_], check=True)
        izpis = subprocess.run([bin_, vh, iz], capture_output=True, text=True).stdout.splitlines()
        ok = 0
        for vrstica in izpis:
            deli = vrstica.split(' ', 2)
            u = deli[1].rsplit('.', 1)[0]
            if deli[0] != 'ok':
                neuspeli[u] = deli[2] if len(deli) > 2 else 'napaka'
                continue
            razlog = obdelaj(f'{iz}/{u}.png', f'{MAPA}/{u}.webp')
            if razlog:
                neuspeli[u] = razlog
            else:
                ok += 1
    with open(STANJE, 'w') as f:
        json.dump(neuspeli, f, indent=0, sort_keys=True)
    velikost = sum(os.path.getsize(f) for f in glob.glob(f'{MAPA}/*.webp'))
    print(f'  ✅ novih izrezov {ok}, neuspelih skupaj {len(neuspeli)}; mapa {velikost // 1024} KB')


if __name__ == '__main__':
    main()
