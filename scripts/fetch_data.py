#!/usr/bin/env python3
"""
KZS Data Fetcher — Incremental, brez PBP (PBP je ločen job).

Generira data/{key}_pregled.json — majhen JSON (~200-400 KB) z že-agregiranimi
igralci (totali) + tekmami + game logom. Aplikacija ga naloži PRVEGA → Pregled
se izriše takoj, veliki _stats.json pa se naloži v ozadju. bElo/power/MVP še
vedno računa brskalnik (iz teh totalov), zato ni podvajanja logike.

SEZONA IN ID-ji SE ODKRIJEJO SAMI:
  - Sezona: najnovejša z objavljenim koledarjem (ali --season N / env SEASON_ID).
  - competitionId in vse faze (vključno s končnico, ki jo KZS doda med sezono)
    se preberejo iz /competitions/?seasonId=N in /competitions/{id}.
  Trdo kodiranih phase_ids in seznamov ekip ni več — ob novi sezoni ni treba
  ničesar ročno posodabljati.
"""

import hashlib, json, time, re, urllib.request, os, sys
from datetime import datetime, timezone, timedelta

API_BASE  = "https://api.kzs.si/api/v1/public"
FIBA_BASE = "https://fibalivestats.dcd.shared.geniussports.com/data"

# Katero tekmovanje je katera liga. Iščemo po SPOLU + KATEGORIJI + RANGU + TIPU,
# ker je ta četverica pri KZS enolična in stabilna čez sezone. Imena namenoma
# NE zahtevamo: 1. liga se imenuje po sponzorju ("Liga OTP banka") in se lahko
# preimenuje — 'name' je zato le pričakovana oznaka, ob odstopanju opozorimo.
LEAGUES = {
    'liga1': {'name': 'Liga OTP banka', 'gender': 'MALE',
              'category': 'ABSOLUTE', 'rank': 'FIRST',  'type': 'LEAGUE'},
    'liga2': {'name': '2. SKL',         'gender': 'MALE',
              'category': 'ABSOLUTE', 'rank': 'SECOND', 'type': 'LEAGUE'},
    # 3. SKL ni na FIBA LiveStats: tekme imajo v KZS zapisan fibaLiveStatsUrl,
    # a je nominalen — feed vrne 403 za letosnje in lanske tekme, liga3_pbp.json
    # ima 0 tekem v obeh sezonah. Zapisnike vnasajo samo v KZS. Brez tega bi
    # zajem PBP vsak ponedeljek zaman trkal na 180 tekem.
    'liga3': {'name': '3. SKL',         'gender': 'MALE',
              'category': 'ABSOLUTE', 'rank': 'THIRD',  'type': 'LEAGUE',
              'fiba': False},
}

SEASON_LABELS = {22:'2021/22',23:'2022/23',24:'2023/24',25:'2024/25',26:'2025/26',
                 27:'2026/27',28:'2027/28',29:'2028/29',30:'2029/30'}

# Koliko najnovejših sezon preverimo, preden obupamo (KZS ima vnaprej
# ustvarjene prazne sezone, zato jih je treba nekaj preskočiti).
MAX_SEASON_LOOKBACK = 6

FORCE_FULL  = '--full'  in sys.argv
FETCH_PBP   = '--pbp'   in sys.argv
STATS_ONLY  = '--stats' in sys.argv
# Polja KZS, ki jih ne uporablja ne stran ne skripte. Datoteka je bila tretjino
# večja, brskalnik pa jo razčleni ob vsakem obisku. Dodatek polja: odstrani ga tu.
ODVECNO_TEKMA = ('moveRequests', 'delegationChanges', 'commissioner', 'refereeController', 'conclusions',
                 'liveStreams', 'delegated', 'sportHallAddress', 'matchEvaluationId', 'gameIndex', 'sportHallId',
                 'firstTeamId', 'secondTeamId', 'isFirstTeamPlaceholder', 'isSecondTeamPlaceholder',
                 'secondTeamShortName', 'firstTeamShortName', 'scoreInsertedManually')
ODVECNO_IGRALEC = ('twoPPerc', 'threePPerc', 'fTPerc', 'fgPerc', 'assistsTurnoverRatio', 'defensiveRating',
                   'efficiencyGameScore', 'fastBreakPointsAttempted', 'fastBreakPointsMade', 'usagePercentage',
                   'mVPVotes', 'offensiveRating', 'pER', 'pointsInThePaintAttempted', 'pointsInThePaintMade',
                   'secondChancePointsAttempted', 'secondChancePointsMade', 'trueShootingAttempts',
                   'trueShootingPercentage', 'captain')
OSVEZI_UR   = 5    # na koliko ur znova preberemo vse zapisnike sezone (vsak 6-urni zagon)

def fetch_json(url, retries=3):
    for i in range(retries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, timeout=15) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            print(f"  Err ({i+1}): {e}")
            time.sleep(i + 1)
    return None

# ════════════════════════════════════════════════════════════
# ODKRIVANJE SEZONE IN TEKMOVANJ
# ════════════════════════════════════════════════════════════
def _arg_season():
    if '--season' in sys.argv:
        i = sys.argv.index('--season')
        if i + 1 < len(sys.argv):
            return int(sys.argv[i + 1])
    if os.environ.get('SEASON_ID'):
        return int(os.environ['SEASON_ID'])
    return None

def find_competitions(season_id):
    """{key: (competitionId, ime)} — poišče naše lige (1 klic)."""
    d = fetch_json(f"{API_BASE}/competitions/?seasonId={season_id}")
    items = (d or {}).get('data', {}).get('items', [])
    found = {}
    for key, spec in LEAGUES.items():
        cands = [c for c in items
                 if c.get('gender') == spec['gender']
                 and c.get('category') == spec['category']
                 and c.get('rank') == spec['rank']
                 and c.get('type') == spec['type']]
        if not cands:
            continue
        # Če jih je kdaj več, ima prednost pričakovano ime.
        c = next((x for x in cands if x.get('name') == spec['name']), cands[0])
        if c.get('name') != spec['name']:
            print(f"  ⚠ {key}: tekmovanje se zdaj imenuje '{c.get('name')}' "
                  f"(pričakovano '{spec['name']}') — uporabljam ga naprej")
        found[key] = (c['id'], c.get('name') or spec['name'])
    return found

def fetch_phases(comp_id):
    """[{'id':…, 'name':…, 'groups':[gid,…]}] — vključno s končnico, če že obstaja."""
    d = fetch_json(f"{API_BASE}/competitions/{comp_id}")
    out = []
    for p in (d or {}).get('data', {}).get('phases', []):
        out.append({'id': p['id'], 'name': p.get('name', ''),
                    'groups': [g['id'] for g in p.get('groups', []) if g.get('id')]})
    return out

def resolve_season():
    """
    Vrne (season_id, {key: {'id':…, 'name':…, 'phases':[…]}}).
    Brez --season/SEASON_ID vzame najnovejšo sezono, ki ima že objavljen koledar
    1. lige — tako se ob začetku nove sezone preklopi sama.
    """
    forced = _arg_season()
    d = fetch_json(f"{API_BASE}/seasons/")
    items = (d or {}).get('data', {}).get('items', [])
    # POZOR: ID-ji sezon pri KZS NISO kronološki (npr. id 39 = 1999/2000),
    # zato razvrščamo po začetni letnici iz imena ("2026/2027" → 2026).
    # KZS ima tudi vnaprej ustvarjene prazne sezone (2027/28 …), zato gremo po
    # vrsti navzdol do prve, ki ima tekmovanja IN objavljen koledar.
    def start_year(s):
        try:
            return int(str(s.get('name', ''))[:4])
        except ValueError:
            return 0
    newest = sorted(items, key=start_year, reverse=True)
    candidates = [forced] if forced else [s['id'] for s in newest[:MAX_SEASON_LOOKBACK]]

    for sid in candidates:
        ids = find_competitions(sid)
        if 'liga1' not in ids:
            if not forced:
                continue          # prazna/vnaprej ustvarjena sezona
            raise SystemExit(f"Sezona {sid}: ne najdem tekmovanja '{LEAGUES['liga1']['name']}'")
        if not forced:
            # sprejmi le sezono, ki ima že objavljen koledar 1. lige
            probe = fetch_json(f"{API_BASE}/matches/?competitionId={ids['liga1'][0]}&seasonId={sid}&limit=1")
            if not (probe or {}).get('data', {}).get('items'):
                print(f"  (sezona {sid}: koledar še ni objavljen — preverjam starejšo)")
                continue
        comps = {key: {'id': cid, 'name': cname, 'phases': fetch_phases(cid)}
                 for key, (cid, cname) in ids.items()}
        return sid, comps

    raise SystemExit("Ne najdem sezone z objavljenim koledarjem. Podaj ročno: --season N")

# POZOR: KZS API IGNORIRA parameter &page — vsaka "stran" vrne isti prvi sveženj.
# Delujoč način strani je &offset (in &limit sprejme tudi vrednosti nad 200).
# Prav tako je &competitionPhaseGroupId pri nekaterih tekmovanjih tiho ignoriran,
# zato pobiramo po FAZAH, skupino pa preberemo iz podatkov same tekme.
PAGE_LIMIT = 1000

def fetch_phase(comp_id, phase_id=None, limit=PAGE_LIMIT, max_pages=50):
    all_items = []
    offset = 0
    for _ in range(max_pages):
        url = (f"{API_BASE}/matches/?competitionId={comp_id}&seasonId={SEASON_ID}"
               f"&limit={limit}&offset={offset}")
        if phase_id: url += f"&competitionPhaseId={phase_id}"
        data = fetch_json(url)
        items = data.get('data', {}).get('items', []) if data else []
        if not items: break
        all_items.extend(items)
        if len(items) < limit: break
        offset += limit
        time.sleep(0.1)
    return all_items

def fetch_all_matches(key, lg):
    """
    Pobere vse tekme lige: za vsako odkrito fazo posebej, nato odstrani dvojnike
    in tekme drugih tekmovanj. Filter po competitionId nadomešča nekdanje
    sezonske sezname ekip.
    """
    all_items = []
    for ph in lg['phases']:
        all_items.extend(fetch_phase(lg['id'], ph['id']))
    if not lg['phases']:   # faz (še) ni — poberi celo tekmovanje naenkrat
        all_items = fetch_phase(lg['id'])

    seen = set()
    matches = [m for m in all_items if not (m['id'] in seen or seen.add(m['id']))]
    matches = [m for m in matches
               if any(c.get('competitionId') == lg['id']
                      for c in m.get('competitions', [{}]))]

    # id kot zadnje merilo → izpis je enak ne glede na vrstni red pobiranja faz
    matches.sort(key=lambda m: (m['round'], m.get('dateTime', ''), m['id']))
    return matches

def load_existing_stats(key):
    """Obstoječi podatki — a le, če so iz ISTE sezone. Ob prehodu v novo sezono
    začnemo prazno, da se stara sezona ne vleče naprej (arhiv jo že hrani)."""
    path = f"data/{key}_stats.json"
    if not os.path.exists(path):
        return None
    with open(path) as f:
        data = json.load(f)
    prev = data.get('seasonId')
    if prev is not None and prev != SEASON_ID:
        print(f"  ↻ nova sezona ({prev} → {SEASON_ID}) — {path} začenjam prazno")
        return None
    return data

def load_existing_pbp(key):
    path = f"data/{key}_pbp.json"
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        data = json.load(f)
    prev = data.get('seasonId')
    if prev is not None and prev != SEASON_ID:
        return {}
    return data.get('pbp', {})

def needs_full_fetch(existing):
    if FORCE_FULL or not existing:
        return True
    updated = datetime.fromisoformat(existing['updatedAt'].replace('Z', '+00:00'))
    age_h = (datetime.now(timezone.utc) - updated).total_seconds() / 3600
    return age_h > 24 * 7

def fetch_lestvica(comp_id):
    """
    Uradni vrstni red KZS: {faza: {ekipa: mesto}}. Stran ga uporabi pri ekipah z
    enakim stevilom tock — KZS med sezono razvrsca po razliki v kosih, po koncu
    rednega dela po medsebojnih tekmah, in tega ni treba ugibati.
    """
    d = fetch_json(f"{API_BASE}/matches/standings?competitionId={comp_id}")
    out = {}
    for ph in ((d or {}).get('data') or {}).get('phases') or []:
        skupine = ([ph['standings']] if ph.get('standings')
                   else [g.get('standings') or [] for g in ph.get('groups') or []])
        red = {s['teamName']: i + 1 for st in skupine for i, s in enumerate(st)}
        if red:
            out[(ph.get('competitionPhase') or {}).get('name')] = red
    return out


def zozi_tekme(matches):
    return [{k: v for k, v in m.items() if k not in ODVECNO_TEKMA} for m in matches]


def zozi_zapisnike(stats):
    for md in stats.values():
        for stran in ('firstTeam', 'secondTeam'):
            t = (md or {}).get(stran)
            if not t:
                continue
            t.pop('staff', None)
            for z in (t.get('playerStats') or []) + [t.get('teamStats') or {}]:
                for k in ODVECNO_IGRALEC:
                    z.pop(k, None)
    return stats


def cas_za_osvezitev(existing):
    """Ali je cas, da znova preberemo vse zapisnike sezone (enkrat na OSVEZI_UR)."""
    zadnja = (existing or {}).get('statsOsvezeno')
    if not zadnja:
        return True
    dt = datetime.fromisoformat(zadnja.replace('Z', '+00:00'))
    return (datetime.now(timezone.utc) - dt).total_seconds() / 3600 >= OSVEZI_UR


def fetch_stats_incremental(matches, existing_stats, osvezi=False):
    """
    Zapisnike novih tekem in tekem zadnjih 48 ur beremo ob vsakem zagonu.
    KZS pa zapisnike popravlja tudi tedne kasneje: novembra 2026 je bilo 21 od 124
    tekem drugacnih, kot smo jih hranili, zato je bila statistika strani drugacna
    od uradne. Zato na OSVEZI_UR ur (osvezi=True) preberemo vse.
    Kjer se zapisnik ni spremenil (_kzs = prstni odtis odgovora KZS), obdrzimo
    shranjenega, ker ima lahko dopolnitve iz FIBA.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(hours=48)
    needs = []
    for m in matches:
        if m['status'] != 'FINISHED': continue
        mid = str(m['id'])
        has = mid in existing_stats
        try:
            dt = datetime.fromisoformat(m['dateTime'].replace('Z', '+00:00'))
        except:
            dt = datetime.min.replace(tzinfo=timezone.utc)
        if osvezi or not has or dt > cutoff:
            needs.append(m)

    if not needs:
        print(f"  Stats: vse shranjeno ({len(existing_stats)})")
        return existing_stats

    print(f"  Stats: fetcham {len(needs)} tekem...")
    stats = dict(existing_stats)
    spremenjenih = 0
    for i, m in enumerate(needs):
        d = fetch_json(f"{API_BASE}/matches/{m['id']}/stats")
        if d and d.get('data'):
            nov = d['data']
            odtis = hashlib.sha1(json.dumps(nov, sort_keys=True).encode()).hexdigest()[:16]
            staro = stats.get(str(m['id']))
            if staro:
                for side in ('firstTeam','secondTeam'):
                    numbers = {p['playerId']:p.get('jerseyNumber') for p in nov.get(side,{}).get('playerStats',[])}
                    for p in staro.get(side,{}).get('playerStats',[]):
                        if numbers.get(p['playerId']) is not None:
                            p['jerseyNumber'] = numbers[p['playerId']]
            if not staro or staro.get('_kzs') != odtis:
                nov['_kzs'] = odtis
                stats[str(m['id'])] = nov
                spremenjenih += staro is not None
        if (i+1) % 10 == 0:
            print(f"  Stats {i+1}/{len(needs)}")
        time.sleep(0.1)
    if spremenjenih:
        print(f"  Stats: {spremenjenih} zapisnikov je KZS spremenil")
    return stats

# ════════════════════════════════════════════════════════════
# DOPOLNJEVANJE IZ FIBA
# ════════════════════════════════════════════════════════════
# KZS zapisnik ni vedno poln. Izmerjeno 9.10.2026 je bila tekma 108335
# (LTH Castings 65:59 Grosuplje) v KZS zabelezena samo s tockami — nic skokov,
# asistenc in minut — medtem ko je FIBA imela vse. Preveritev vseh ostalih
# tekem je pokazala, da se vira do zadnje stevilke ujemata, zato je FIBA
# zanesljiv vir za zapolnitev vrzeli.
#
# Dopolnjujemo SAMO kratek zapisnik (ekipa brez minut in skokov). Prej smo
# dopolnili vsako nicelno polje, tudi v polnem zapisniku, in iz prave nicle KZS
# naredili FIBA vrednost; statistika se je razsla od uradne.
#
# MEJA, KI JE NE PRESTOPIMO: tocke in zadeti meti (2PM, 3PM, FTM) dolocajo
# koncni rezultat in ostanejo taki, kot jih je zapisal KZS. Dopolnjujemo samo
# tisto, cesar KZS ni zabelezil. Tako se ekipni sestevek ne more raziti z
# uradnim izidom.
FIBA_FILL = {
    'minutes':           ('sMinutes', 'min'),
    'offensiveRebounds': ('sReboundsOffensive', None),
    'defensiveRebounds': ('sReboundsDefensive', None),
    'totalRebounds':     ('sReboundsTotal', None),
    'assists':           ('sAssists', None),
    'steals':            ('sSteals', None),
    'turnovers':         ('sTurnovers', None),
    'blocksInFavor':     ('sBlocks', None),
    'blocksAgainst':     ('sBlocksReceived', None),
    'twoPA':             ('sTwoPointersAttempted', None),
    'threePA':           ('sThreePointersAttempted', None),
    'fgA':               ('sFieldGoalsAttempted', None),
    'fTA':               ('sFreeThrowsAttempted', None),
    'foulCommited':      ('sFoulsPersonal', None),
    'foulReceived':      ('sFoulsOn', None),
    'plusMinus':         ('sPlusMinusPoints', None),
}


def _norm(s):
    s = (s or '').lower()
    for a, b in (('č','c'),('ć','c'),('š','s'),('ž','z'),('đ','d')):
        s = s.replace(a, b)
    return re.sub(r'[^a-z]', '', s)


def _kljuc(ime, priimek):
    return f"{_norm(priimek)}|{_norm(ime)}"


def _najdi_fiba(fib, ime, priimek):
    """
    FIBA igralec po polnem imenu; po priimku in zacetnici le, ce je tak en sam.
    Prej je bil kljuc vedno priimek + zacetnica: brata z isto zacetnico (Tin in
    Tilen Malovcic, Mark in Maks Ciperle) sta imela isti kljuc in eden je dobil
    stevilke drugega.
    """
    f = fib.get(_kljuc(ime, priimek))
    if f:
        return f
    pr, zac = _norm(priimek), _norm(ime)[:1]
    kand = [v for k, v in fib.items() if k.split('|')[0] == pr and k.split('|')[1][:1] == zac]
    return kand[0] if len(kand) == 1 else None


def kratek_zapisnik(ekipa):
    """KZS je zabelezil le tocke: nihce v ekipi nima minut ne skokov."""
    ps = (ekipa or {}).get('playerStats') or []
    return bool(ps) and not any((p.get('minutes') or 0) > 0 or (p.get('totalRebounds') or 0) > 0 for p in ps)


def _fiba_min(v):
    """'28:13' -> 28.2"""
    try:
        mm, ss = str(v).split(':')
        return round(int(mm) + int(ss) / 60.0, 1)
    except Exception:
        return 0


def dopolni_iz_fibe(matches, stats):
    """Zapolni vrzeli v KZS zapisniku s podatki iz FIBA LiveStats."""
    kandidati = []
    for m in matches:
        if m.get('status') != 'FINISHED' or not m.get('fibaLiveStatsUrl'):
            continue
        md = stats.get(str(m['id']))
        if not md or md.get('_fibaCheck'):
            continue                      # ze pregledano ob prejsnjem zagonu
        if not kratek_zapisnik(md.get('firstTeam')) and not kratek_zapisnik(md.get('secondTeam')):
            md['_fibaCheck'] = 'polno'    # KZS ima vse, FIBA ni potrebna
            continue
        kandidati.append(m)
    if not kandidati:
        return stats, 0

    print(f"  FIBA dopolnitev: pregledujem {len(kandidati)} tekem...")
    dopolnjenih = 0
    for m in kandidati:
        md = stats[str(m['id'])]
        fid = m['fibaLiveStatsUrl'].rstrip('/').split('/')[-1]
        d = fetch_json(f"{FIBA_BASE}/{fid}/data.json")
        time.sleep(0.4)
        tm = (d or {}).get('tm') or {}
        if not tm.get('1') or not tm.get('2'):
            md['_fibaCheck'] = 'ni'       # ni na FIBA (npr. 3. SKL)
            continue

        polj = 0
        for ti, kzs_key in enumerate(('firstTeam', 'secondTeam')):
            if not kratek_zapisnik(md.get(kzs_key)):
                continue
            fib = {}
            for pl in ((tm.get(str(ti + 1)) or {}).get('pl') or {}).values():
                fib[_kljuc(pl.get('firstName'), pl.get('familyName'))] = pl
            for ps in ((md.get(kzs_key) or {}).get('playerStats') or []):
                f = _najdi_fiba(fib, ps.get('matchTeamPlayerFirstname'),
                                ps.get('matchTeamPlayerLastname'))
                if not f:
                    continue
                for kzs_f, (fiba_f, kind) in FIBA_FILL.items():
                    if ps.get(kzs_f):          # KZS ima vrednost -> ne diramo
                        continue
                    v = _fiba_min(f.get(fiba_f)) if kind == 'min' else (f.get(fiba_f) or 0)
                    if v:
                        ps[kzs_f] = v
                        polj += 1
                # PIR izracunamo sami, ker ga KZS pri kratkem zapisniku pusti na 0.
                if not ps.get('efficiencyCustom') and ps.get('totalRebounds'):
                    zgreseni = ((ps.get('fgA') or 0) - (ps.get('fgM') or 0)) + \
                               ((ps.get('fTA') or 0) - (ps.get('fTM') or 0))
                    ps['efficiencyCustom'] = (
                        (ps.get('points') or 0) + (ps.get('totalRebounds') or 0)
                        + (ps.get('assists') or 0) + (ps.get('steals') or 0)
                        + (ps.get('blocksInFavor') or 0) + (ps.get('foulReceived') or 0)
                    ) - (zgreseni + (ps.get('turnovers') or 0)
                         + (ps.get('blocksAgainst') or 0) + (ps.get('foulCommited') or 0))
        md['_fibaCheck'] = 'dopolnjeno' if polj else 'ok'
        if polj:
            dopolnjenih += 1
            print(f"    + {m['id']} {m.get('firstTeamName')} vs {m.get('secondTeamName')}: {polj} polj")
    if dopolnjenih:
        print(f"  FIBA dopolnitev: {dopolnjenih} tekem dopolnjenih")
    else:
        print("  FIBA dopolnitev: vrzeli ni bilo")
    return stats, dopolnjenih


def fetch_pbp_incremental(matches, existing_pbp):
    def brez_rezultata(mid):
        ev = existing_pbp.get(mid) or []
        return bool(ev) and 's1' not in (ev[0] or {})

    # Enkratna dopolnitev: prej smo zavrgli menjave in osebne napake ter nismo
    # shranili zacetne peterke — brez tega ni minut in napak po cetrtinah.
    def brez_menjav(mid):
        ev = existing_pbp.get(mid) or []
        return bool(ev) and not any((e or {}).get('actionType') == 'starter' for e in ev)

    needs = [m for m in matches
             if m['status'] == 'FINISHED'
             and m.get('fibaLiveStatsUrl')
             and (str(m['id']) not in existing_pbp
                  or brez_rezultata(str(m['id']))     # enkratna dopolnitev s s1/s2
                  or brez_menjav(str(m['id'])))]      # enkratna dopolnitev z menjavami

    if not needs:
        print(f"  PBP: vse shranjeno ({len(existing_pbp)})")
        return existing_pbp

    print(f"  PBP: fetcham {len(needs)} novih tekem...")
    pbp = dict(existing_pbp)
    for i, m in enumerate(needs):
        fid = m['fibaLiveStatsUrl'].rstrip('/').split('/')[-1]
        d = fetch_json(f"{FIBA_BASE}/{fid}/data.json")
        if d and d.get('pbp'):
            pbp[str(m['id'])] = [
                # s1/s2 = pravi tekoci rezultat ob dogodku. Prej ju nismo
                # shranjevali, zato ga aplikacija ni mogla pokazati in si ga
                # je izracunavala iz "lead" — napacno.
                {k: ev.get(k,'') for k in
                 ('gt','period','periodType','lead','tno','actionType','subType',
                  'success','firstName','familyName','s1','s2')}
                for ev in d['pbp']
                if ev.get('actionType') in ('2pt','3pt','freethrow','turnover','assist','rebound','block','steal',
                                            'foul','substitution')
            ]
            # Zacetna peterka kot dogodek "starter" NA KONCU (seznam je od
            # najnovejsega naprej — obrnjen jo da na zacetek tekme). Iz nje in
            # menjav stran izracuna minute po cetrtinah; preverjeno: vsi
            # igralci na 2 s natancno z uradnimi minutami FIBA.
            for tno in ('1', '2'):
                for pl in ((d.get('tm') or {}).get(tno) or {}).get('pl', {}).values():
                    if pl.get('starter'):
                        pbp[str(m['id'])].append({
                            'gt': '10:00', 'period': 1, 'periodType': 'REGULAR', 'lead': 0,
                            'tno': int(tno), 'actionType': 'starter', 'subType': '', 'success': '',
                            'firstName': pl.get('firstName', ''), 'familyName': pl.get('familyName', ''),
                            's1': 0, 's2': 0})
        if (i+1) % 5 == 0:
            print(f"  PBP {i+1}/{len(needs)}")
        time.sleep(0.4)
    return pbp

# ════════════════════════════════════════════════════════════
# PREGLED JSON — agregirani igralci (totali) za hitro nalaganje
# Zrcali aggregatePlayers() v HTML. Brez surovih matchStats.
# Aplikacija iz tega izračuna bElo/power/MVP (ista logika kot prej).
# ════════════════════════════════════════════════════════════
def normalize_team(name):
    # zrcali normalizeTeamName v HTML (osnovna verzija — trim).
    # Če imaš v HTML posebne preslikave imen, jih dodaj sem.
    return (name or '').strip()

def build_pregled(matches, stats):
    """Vrne kompakten dict: tekme (minimalno) + agregirani igralci (totali) + game log."""
    valid_ids = set(m['id'] for m in matches)
    round_by_id = {m['id']: m.get('round', 0) for m in matches}

    byKey = {}      # pid_team → totali
    gamelog = {}    # pid → [{round,matchId,team,pts,reb,ast,efe,min}]

    for md in stats.values():
        if not md: continue
        mid = md.get('matchId')
        if mid not in valid_ids: continue
        rnd = round_by_id.get(mid, 0)
        for teamData in (md.get('firstTeam'), md.get('secondTeam')):
            if not teamData or not teamData.get('playerStats'): continue
            team = normalize_team(teamData.get('teamName'))
            for ps in teamData['playerStats']:
                # Tako steje tudi KZS. Prej je izpadel, kdor ni imel ne tock ne
                # minut: v 3. SKL (brez minut) vsak, ki ni zadel.
                if not ps.get('played'):
                    continue
                pid = ps.get('playerId')
                key = f"{pid}_{team}"
                if key not in byKey:
                    byKey[key] = {
                        'name': (ps.get('matchTeamPlayerFirstname','').strip()+' '+
                                 ps.get('matchTeamPlayerLastname','').strip()).strip(),
                        'team': team,
                        'born': int(ps.get('matchTeamPlayerYearOfBirth') or 0),
                        'pid': pid,
                        'T':0,'MIN':0,'fg2m':0,'fg2a':0,'fg3m':0,'fg3a':0,'ftm':0,'fta':0,
                        'toc':0,'nap':0,'obr':0,'pod':0,'sto':0,'izs':0,'izg':0,'pz':0,
                        'blk':0,'pre':0,'pm':0,'efe':0,'pip':0,'fb':0,'sc':0
                    }
                p = byKey[key]
                p['T']+=1; p['MIN']+=ps.get('minutes',0)
                p['fg2m']+=ps.get('twoPM',0); p['fg2a']+=ps.get('twoPA',0)
                p['fg3m']+=ps.get('threePM',0); p['fg3a']+=ps.get('threePA',0)
                p['ftm']+=ps.get('fTM',0); p['fta']+=ps.get('fTA',0)
                p['toc']+=ps.get('points',0)
                p['nap']+=ps.get('offensiveRebounds',0); p['obr']+=ps.get('defensiveRebounds',0)
                p['pod']+=ps.get('assists',0); p['sto']+=ps.get('steals',0)
                p['izg']+=ps.get('turnovers',0); p['pz']+=ps.get('foulCommited',0)
                p['blk']+=ps.get('blocksInFavor',0); p['pre']+=ps.get('blocksAgainst',0)
                p['pm']+=ps.get('plusMinus',0)
                p['efe']+=(ps.get('efficiencyCustom') or ps.get('efficiency') or 0)
                p['pip']+=ps.get('pointsInThePaint',0)
                p['fb']+=ps.get('pointsFastBreak',0)
                p['sc']+=ps.get('pointsSecondChance',0)
                p['izs']+=ps.get('foulReceived',0)
                # game log (za trend / MVP po krogih)
                gl = gamelog.setdefault(pid, [])
                if not any(g['matchId']==mid for g in gl):
                    gl.append({
                        'round':rnd,'matchId':mid,'team':team,
                        'pts':ps.get('points',0),
                        'reb':ps.get('offensiveRebounds',0)+ps.get('defensiveRebounds',0),
                        'ast':ps.get('assists',0),
                        'efe':ps.get('efficiencyCustom') or ps.get('efficiency') or 0,
                        'min':ps.get('minutes',0),
                        # za Game Score (MVP kola) — prej jih ni bilo in MVP kola
                        # ni poznal ukradenih zog, blokad ne izgub
                        'fgm':(ps.get('twoPM') or 0)+(ps.get('threePM') or 0),
                        'fga':(ps.get('twoPA') or 0)+(ps.get('threePA') or 0),
                        'ftm':ps.get('fTM') or 0,'fta':ps.get('fTA') or 0,
                        'orb':ps.get('offensiveRebounds') or 0,'drb':ps.get('defensiveRebounds') or 0,
                        'stl':ps.get('steals') or 0,'blk':ps.get('blocksInFavor') or 0,
                        'pf':ps.get('foulCommited') or 0,'tov':ps.get('turnovers') or 0,
                    })

    # tekme — samo polja, ki jih Pregled rabi (rezultati, imena, datum, faza)
    slim_matches = [{
        'id':m['id'],'round':m.get('round',0),'status':m['status'],
        'dateTime':m.get('dateTime',''),
        'firstTeamName':m['firstTeamName'],'secondTeamName':m['secondTeamName'],
        'firstTeamScore':m.get('firstTeamScore'),'secondTeamScore':m.get('secondTeamScore'),
        'firstTeamLogoUuid':m.get('firstTeamLogoUuid'),'secondTeamLogoUuid':m.get('secondTeamLogoUuid'),
        # faza: brez nje ELO in lestvica na hitrem pregledu ne najdeta nobene tekme
        'competitions':[{k:c.get(k) for k in ('competitionPhaseName','competitionPhaseGroupName')}
                        for c in (m.get('competitions') or [])[:1]],
    } for m in matches]

    players = list(byKey.values())

    # MVP — že-izračunan (zrcali calcMvpScore + getLeaguePlayers v HTML),
    # da je junak na Pregledu ZAGOTOVO isti kot pri polnih podatkih.
    n_finished = sum(1 for m in matches if m['status']=='FINISHED')
    min_t = max(1, round(n_finished*0.3/5))
    grouped = {}
    for p in players:
        k = f"{p['name']}_{p['born']}"
        if k not in grouped:
            grouped[k] = dict(p)
        else:
            for fld in ('T','MIN','fg2m','fg2a','fg3m','fg3a','ftm','fta','toc','nap','obr',
                        'pod','sto','izs','izg','pz','blk','pre','pm','efe','pip','fb','sc'):
                grouped[k][fld] += p[fld]
    # Zrcali calcMvpScore v index.html: Game Score na tekmo x uspeh ekipe
    # (0,8 + 0,4 x delez zmag na tekmah, ki jih je igral).
    rez = {m['id']: m for m in matches if m['status']=='FINISHED'}
    def zmaga(mid, team):
        m = rez.get(mid)
        if not m: return None
        if m['firstTeamName']==team: return (m.get('firstTeamScore') or 0) > (m.get('secondTeamScore') or 0)
        if m['secondTeamName']==team: return (m.get('secondTeamScore') or 0) > (m.get('firstTeamScore') or 0)
        return None
    def mvp_score(p):
        t = max(p['T'],1)
        gs = (p['toc'] + 0.4*(p['fg2m']+p['fg3m']) - 0.7*(p['fg2a']+p['fg3a'])
              - 0.4*(p['fta']-p['ftm']) + 0.7*p['nap'] + 0.3*p['obr'] + p['sto']
              + 0.7*p['pod'] + 0.7*p['blk'] - 0.4*p['pz'] - p['izg']) / t
        z = [zmaga(g['matchId'], g['team']) for g in gamelog.get(p['pid'], [])]
        z = [x for x in z if x is not None]
        return gs * ((0.8 + 0.4*sum(z)/len(z)) if z else 1)
    elig = [p for p in grouped.values() if p['T']>=min_t]
    mvp_pid = max(elig, key=mvp_score)['pid'] if elig else None

    return {'players':players, 'matches':slim_matches, 'gamelog':gamelog, 'mvpPid':mvp_pid}

def process_league(key, lg):
    phase_desc = ', '.join(f"{p['name']}({p['id']})" for p in lg['phases']) or 'brez faz'
    print(f"\n--- {lg['name']} · comp {lg['id']} · {phase_desc} ---")
    existing = load_existing_stats(key)

    matches = fetch_all_matches(key, lg)
    finished = [m for m in matches if m['status'] == 'FINISHED']
    live     = [m for m in matches if m['status'] == 'LIVE']
    print(f"  {len(matches)} tekem | {len(finished)} končanih | {len(live)} v živo")
    print(f"  Ekipe: {len(set(m['firstTeamName'] for m in matches))}")

    # Varovalka: če API vrne nič tekem, obstoječih datotek NE povozimo s praznimi.
    if not matches and os.path.exists(f"data/{key}_stats.json"):
        print(f"  ⚠ API ni vrnil nobene tekme — obdržim obstoječe datoteke")
        return []

    existing_stats = existing.get('matchStats', {}) if existing else {}
    osvezi = cas_za_osvezitev(existing)
    stats = fetch_stats_incremental(matches, existing_stats, osvezi)
    # Kjer KZS zapisnik ni poln, vrzeli zapolnimo iz FIBA (tocke in zadetih
    # metov ne diramo — ti dolocajo uradni izid).
    if LEAGUES.get(key, {}).get('fiba') is not False:
        stats, _ = dopolni_iz_fibe(matches, stats)

    lestvica = fetch_lestvica(lg['id']) or (existing or {}).get('uradnaLestvica') or {}

    now = datetime.now(timezone.utc).isoformat()
    payload = {'updatedAt': now, 'league': lg['name'], 'seasonId': SEASON_ID,
               'uradnaLestvica': lestvica,
               'statsOsvezeno': now if osvezi else (existing or {}).get('statsOsvezeno'),
               'allMatches': zozi_tekme(matches), 'matchStats': zozi_zapisnike(stats)}
    stats_file = f"data/{key}_stats.json"
    with open(stats_file, 'w') as f:
        json.dump(payload, f, ensure_ascii=False, separators=(',',':'))
    print(f"  ✅ {stats_file} ({os.path.getsize(stats_file)//1024} KB)")

    # ── PREGLED JSON (majhen, za hitro prvo nalaganje) ──
    try:
        pregled = build_pregled(matches, stats)
        pregled['updatedAt'] = now
        pregled['uradnaLestvica'] = lestvica
        pregled['league'] = lg['name']
        pregled['seasonId'] = SEASON_ID   # da arhiviranje prepozna sezono datoteke
        pregled_file = f"data/{key}_pregled.json"
        with open(pregled_file, 'w') as f:
            json.dump(pregled, f, ensure_ascii=False, separators=(',',':'))
        print(f"  ⚡ {pregled_file} ({os.path.getsize(pregled_file)//1024} KB, {len(pregled['players'])} igralcev)")
    except Exception as e:
        print(f"  ! pregled.json: {e}")

    # Verzionirana kopija sezone (za arhiv + medsezonsko primerjavo)
    season_file = f"data/{key}_stats_s{SEASON_ID}.json"
    with open(season_file, 'w') as f:
        json.dump(payload, f, ensure_ascii=False, separators=(',',':'))
    print(f"  📅 {season_file} (arhiv sezone {SEASON_ID})")

    # Posodobi seasons.json manifest
    try:
        sm_path = "data/seasons.json"
        sm = {}
        if os.path.exists(sm_path):
            with open(sm_path) as f: sm = json.load(f)
        seasons = sm.get('seasons', {})
        entry = seasons.get(str(SEASON_ID), {'id': SEASON_ID, 'name': SEASON_LABELS.get(SEASON_ID, f'Sezona {SEASON_ID}'), 'leagues': [], 'files': {}})
        if key not in entry['leagues']:
            entry['leagues'].append(key)
        entry['files'][key] = f"{key}_stats_s{SEASON_ID}.json"
        seasons[str(SEASON_ID)] = entry
        sm['seasons'] = seasons
        sm['current'] = SEASON_ID
        with open(sm_path, 'w', encoding='utf-8') as f:
            json.dump(sm, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"  ! seasons.json: {e}")

    if FETCH_PBP:
        if key == 'liga3':
            print(f"  PBP: liga3 preskočena (FIBA blokira GitHub Actions IP)")
            pbp_file = f"data/{key}_pbp.json"
            if not os.path.exists(pbp_file):
                with open(pbp_file, 'w') as f:
                    json.dump({'updatedAt': now, 'seasonId': SEASON_ID, 'pbp': {}}, f)
        elif LEAGUES.get(key, {}).get('fiba') is False:
            print(f"  PBP preskocen: {lg['name']} ni na FIBA LiveStats")
        else:
            existing_pbp = load_existing_pbp(key)
            pbp = fetch_pbp_incremental(matches, existing_pbp)
            pbp_file = f"data/{key}_pbp.json"
            with open(pbp_file, 'w') as f:
                json.dump({'updatedAt': now, 'seasonId': SEASON_ID, 'pbp': pbp},
                          f, ensure_ascii=False, separators=(',',':'))
            print(f"  ✅ {pbp_file} ({os.path.getsize(pbp_file)//1024} KB)")
    else:
        print(f"  PBP: preskočen (dodaj --pbp za fetch)")

    return [
        {'matchId': m['id'], 'round': m['round'], 'date': m.get('dateTime',''),
         'home': m['firstTeamName'], 'away': m['secondTeamName'],
         'homeScore': m.get('firstTeamScore'), 'awayScore': m.get('secondTeamScore'),
         'attendance': m.get('attendance', 0), 'hall': m.get('sportHallName',''),
         'phase': m.get('competitions',[{}])[0].get('competitionPhaseName',''),
         'phaseGroup': m.get('competitions',[{}])[0].get('competitionPhaseGroupName',''),
        }
        for m in finished if m.get('attendance', 0) > 0
    ]

# ── MAIN ──
os.makedirs('data', exist_ok=True)
mode = 'FULL+PBP' if (FORCE_FULL and FETCH_PBP) else ('FULL' if FORCE_FULL else ('PBP' if FETCH_PBP else 'INCREMENTAL'))
print(f"\n=== KZS Fetcher [{mode}] {datetime.now(timezone.utc).isoformat()} ===")

SEASON_ID, COMPS = resolve_season()
_lg_desc = ', '.join('{}={}'.format(k, v['id']) for k, v in COMPS.items())
print(f"Sezona {SEASON_ID} ({SEASON_LABELS.get(SEASON_ID, '?')}) · lige: {_lg_desc}")

if '--probe' in sys.argv:      # samo pokaži, kaj bi pobral, in končaj
    for key, lg in COMPS.items():
        ms = fetch_all_matches(key, lg)
        teams = sorted({m['firstTeamName'] for m in ms} | {m['secondTeamName'] for m in ms})
        print(f"\n{key}: comp {lg['id']} | faze "
              f"{[(p['id'], p['name'], p['groups']) for p in lg['phases']]}")
        print(f"  {len(ms)} tekem, {len(teams)} ekip: {teams}")
    sys.exit(0)

all_att = {}
for key, lg in COMPS.items():
    all_att[key] = process_league(key, lg)

with open('data/attendance.json', 'w') as f:
    json.dump({'updatedAt': datetime.now(timezone.utc).isoformat(),
               'seasonId': SEASON_ID, 'leagues': all_att},
              f, ensure_ascii=False, separators=(',',':'))
print(f"\n✅ data/attendance.json")
print(f"=== Done! ===")
