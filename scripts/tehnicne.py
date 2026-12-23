"""Tehnične napake 1. in 2. SKL. KZS določa število, FIBA podrobnosti.

python scripts/tehnicne.py                 # tekoča sezona, samo nove ali spremenjene tekme
python scripts/tehnicne.py --season 26     # arhiv
python scripts/tehnicne.py --refresh       # ponovno preveri tudi že zbrane dogodke
"""
import argparse
import json
import re
import time
from pathlib import Path
from urllib.request import Request, urlopen

DATA = Path('data')
KINDS = {
    'technical': 'foulsTechnical',
    'coachTechnical': 'foulsCoachTechnical',
    'benchTechnical': 'foulsBenchTechnical',
    'technicalOther': 'foulsTechnicalOther',
}
SIDES = ('firstTeam', 'secondTeam')


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def norm(name):
    return ' '.join((name or '').casefold().split())


def player_id(event, roster):
    first, last = norm(event.get('firstName')), norm(event.get('familyName'))
    if not first or not last:
        return None
    # FIBA občasno izpusti drugo ime ali doda Jr. Ujemanje mora biti enolično v isti ekipi.
    ids = set()
    for p in roster:
        a, b = norm(p.get('matchTeamPlayerFirstname')), norm(p.get('matchTeamPlayerLastname'))
        if (first == a or a.startswith(first+' ')) and (last == b or last == b+' jr'):
            ids.add(p.get('playerId'))
    return next(iter(ids)) if len(ids) == 1 else None


def fiba(fid, cache):
    if cache:
        return load(cache)
    time.sleep(.15)
    req = Request(f'https://fibalivestats.dcd.shared.geniussports.com/data/{fid}/data.json',
                  headers={'User-Agent': 'Mozilla/5.0'})
    with urlopen(req, timeout=10) as response:
        d = json.load(response)
    return {'actions': [e for e in d['pbp'] if e.get('actionType') == 'foul'
                        and e.get('subType') in KINDS],
            'coaches': [d['tm'][str(j)].get('coach') for j in (1, 2)]}


def details(box, totals, source):
    """Presežnih dogodkov ne izbiramo na slepo. Neznane prejemnike ohranimo v seštevku."""
    out = []
    for side, key in enumerate(SIDES):
        for kind, count in zip(KINDS, totals[side]):
            rows = [e for e in source['actions'] if str(e.get('tno')) == str(side+1)
                    and e.get('subType') == kind and e.get('actionType') == 'foul']
            if len(rows) > count:
                rows = []
            for e in rows + [{} for _ in range(count-len(rows))]:
                item = {'side': side, 'kind': kind}
                if e:
                    item.update(period=e.get('period'), ot=e.get('periodType') == 'OVERTIME',
                                clock=e.get('gt'), order=e.get('actionNumber') or 0)
                    if all(str(e.get(k)).isdigit() for k in ('s1', 's2')):
                        item['score'] = [int(e['s1']), int(e['s2'])]
                    if kind == 'technical':
                        item['name'] = ' '.join((e.get(k) or '').strip() for k in ('firstName','familyName')).strip()
                        item['pid'] = player_id(e, box[key].get('playerStats') or [])
                if kind == 'coachTechnical':
                    item['name'] = (source['coaches'][side] or '').strip()
                out.append(item)
    return sorted(out, key=lambda x: x.get('order', 0), reverse=True)


def build(season=None, cache=None, refresh=False):
    suffix = f'_s{season}' if season else ''
    games = []
    skipped = [0, 0]
    for lg in (1, 2):
        data = load(DATA / f'liga{lg}_stats{suffix}.json')
        if not season:
            season = data['seasonId']
        if data['seasonId'] != season:
            raise ValueError('Različni sezoni v podatkih lig')
        if lg == 1:
            target = DATA / f'tehnicne_s{season}.json'
            old = {g['id']: g for g in load(target)['games']} if target.exists() else {}
        for m in data['allMatches']:
            if m['status'] != 'FINISHED':
                continue
            mid = m['id']
            box = data['matchStats'].get(str(mid), {})
            totals = [[((box.get(side) or {}).get('teamStats') or {}).get(k) for k in KINDS.values()]
                      for side in SIDES]
            if any(type(n) is not int or n < 0 for row in totals for n in row):
                skipped[lg-1] += 1
                continue
            refs = [(m.get(f'referee{j}') or {}).get('person') or {} for j in (1, 2, 3)]
            names = [' '.join((r.get(k) or '').strip() for k in ('firstName','lastName')).strip() for r in refs]
            comp = (m.get('competitions') or [{}])[0]
            fid = (m.get('fibaLiveStatsUrl') or '').rstrip('/').split('/')[-1]
            g = dict(id=mid, lg=lg, date=m['dateTime'], teams=[m[s+'Name'].strip() for s in SIDES],
                     refs=names, phase=comp.get('competitionPhaseName'), round=m.get('round'),
                     events=[])
            games.append(g)
            if not any(map(sum, totals)):
                continue
            previous = old.get(mid, {})
            revision = [fid, box.get('_kzs'), totals]
            unchanged = previous.get('revision') == revision and previous.get('teams') == g['teams']
            if unchanged and not refresh and not previous.get('retry'):
                g.update(revision=revision, events=previous['events'])
                continue
            g['revision'] = revision
            try:
                if not re.fullmatch(r'[0-9]+', fid):
                    raise ValueError('Manjka ID FIBA')
                source = fiba(fid, cache / f'{mid}.json' if cache else None)
                g['events'] = details(box, totals, source)
                if any(not x.get('clock') or (x['kind'] in ('technical','coachTechnical') and not x.get('name'))
                       for x in g['events']):
                    g['retry'] = True
            except (OSError, ValueError, KeyError, TypeError, IndexError) as err:
                print(f'Tekma {mid} · brez podrobnosti FIBA ({err})')
                g['retry'] = True
                g['events'] = previous['events'] if unchanged else details(box, totals, {'actions': [], 'coaches': ['', '']})
    games.sort(key=lambda g:(g['date'], g['id']), reverse=True)
    payload = dict(season=season, skipped=skipped, games=games)
    tmp = target.with_suffix('.tmp')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    tmp.replace(target)
    print(target, '· tekem', len(games), '· tehničnih', sum(len(g['events']) for g in games),
          '· nepopolnih zapisnikov', sum(skipped))
    return payload


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--season', type=int)
    parser.add_argument('--cache', type=Path, help='Lokalni izvlečki FIBA po ID tekme KZS')
    parser.add_argument('--refresh', action='store_true')
    args = parser.parse_args()
    build(args.season, args.cache, args.refresh)
