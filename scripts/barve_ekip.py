#!/usr/bin/env python3
"""
barve_ekip.py — Barva vsake ekipe iz njenega logotipa -> data/barve_ekip.json

Ozadja izrezanih igralcev so v barvi ekipe. Ročni seznam TEAM_COLORS v index.html
pozna le del klubov (ostali dobijo oranžno) in je ponekod zastarel, zato barvo
vzamemo iz logotipa: najpogostejši izraziti odtenek (dovolj nasičen in svetel),
kjer ima oranžna žoga pol teže.

Uporaba:  python scripts/barve_ekip.py
"""
import colorsys
import glob
import io
import json
import os
import subprocess
from collections import defaultdict

from PIL import Image

NEVTRALNA = '#8b919b'    # srebrna za ekipe brez barve v logotipu


def logotipi():
    out = {}
    for f in glob.glob('data/liga*_stats.json'):
        for m in json.load(open(f, encoding='utf-8')).get('allMatches', []):
            for ime, u in ((m.get('firstTeamName'), m.get('firstTeamLogoUuid')), (m.get('secondTeamName'), m.get('secondTeamLogoUuid'))):
                if ime and u:
                    out.setdefault(ime.strip(), u)
    if os.path.exists('data/rosters.json'):
        for L in json.load(open('data/rosters.json', encoding='utf-8')).get('leagues', {}).values():
            for t in L.get('teams', []):
                if t.get('logo'):
                    out.setdefault(t['name'].strip(), t['logo'])
    return out


def slika(u):
    pot = f'data/images/{u}.png'
    b = open(pot, 'rb').read() if os.path.exists(pot) else \
        subprocess.run(['git', 'show', f'HEAD:{pot}'], capture_output=True).stdout
    return Image.open(io.BytesIO(b)).convert('RGBA') if len(b) > 200 else None


def barva(im):
    im.thumbnail((120, 120))
    kosi = defaultdict(list)
    for r, g, b, a in (im.get_flattened_data() if hasattr(im, 'get_flattened_data') else im.getdata()):
        if a < 200:
            continue
        h, s, v = colorsys.rgb_to_hsv(r / 255, g / 255, b / 255)
        if s < .35 or v < .25:
            continue
        kosi[int(h * 24) % 24].append((r, g, b))
    if not kosi:
        return NEVTRALNA       # črno-bel logotip (Branik)
    # Košarkarska žoga (oranžna, 15-40 stopinj) je na mnogih logotipih in bi
    # prevladala nad barvo kluba (ECE Triglav). Pol teže; oranžen klub zmaga vseeno.
    teza = lambda k: len(kosi[k]) * (.5 if 1 <= k <= 2 else 1)
    px = kosi[max(kosi, key=teza)]
    return '#%02x%02x%02x' % tuple(sum(c[i] for c in px) // len(px) for i in range(3))


def main():
    izid = {}
    for ime, u in sorted(logotipi().items()):
        im = slika(u)
        b = barva(im) if im else None
        if b:
            izid[ime] = b
    with open('data/barve_ekip.json', 'w', encoding='utf-8') as f:
        json.dump(izid, f, ensure_ascii=False, indent=0, sort_keys=True)
    print(f'  ✅ data/barve_ekip.json: {len(izid)} ekip')


if __name__ == '__main__':
    main()
