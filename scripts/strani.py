"""Javne kartice, imenik in preverjene dopolnitve. Zaženi iz korena projekta."""
from datetime import datetime
from html import escape
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo
import json
from PIL import Image, ImageDraw, ImageFont

BASE = 'https://blazerculj-max.github.io/Statistika-OTP/'
ROOT = Path('data/strani')
ROOT.mkdir(exist_ok=True)
FONT = 'assets/fonts/BarlowCondensed-Bold.ttf'
files = set()
urls = []


def esc(x):
    return escape(str(x))


def save(file, text):
    files.add(file)
    (ROOT/file).write_text(text, encoding='utf8')


def read(file):
    return json.loads(Path('data', file+'.json').read_text(encoding='utf8'))


def when(m):
    dt = datetime.fromisoformat(m['dateTime'].replace('Z', '+00:00')).astimezone(ZoneInfo('Europe/Ljubljana'))
    return dt.strftime('%d. %m. %Y')+(' · brez ure' if 'T00:00' in m['dateTime'] else dt.strftime(' · %H:%M'))


def recover(m, rows, events):
    """Prikaži le izmerjene točke. V nepopolnih podaljških ni izmišljenih košev."""
    final = (m['firstTeamScore'], m['secondTeamScore'])
    pts = [(x['minute'], x['score1'], x['score2']) for x in rows]
    if not pts or any(None in x for x in pts):
        return
    if pts[-1][1:] == final:
        drops = [i for i in range(1,len(pts)) if any(a>b for a,b in zip(pts[i-1],pts[i]))]
        if not drops:
            return
        # Izloči oba vzorca okoli popravka, ne spreminjaj preostalih meritev.
        bad = {k for i in drops for k in (i-1,i)}
        pts = [x for i,x in enumerate(pts) if i not in bad or i==len(pts)-1]
        note = 'Vzorci ob popravku rezultata so izpuščeni.'
    elif events:
        ticks = {}
        for e in reversed(events):
            if e.get('periodType') != 'REGULAR' or not e.get('gt') or not e.get('period'):
                return
            mins, sec = map(int,e['gt'].split(':'))
            minute = max(1,10*int(e['period'])-mins)
            ticks[minute] = (minute,int(e['s1'] or 0),int(e['s2'] or 0))
        pts = list(ticks.values())
        note = 'Potek iz dogodkov FIBA, zbranih po minutah.'
    elif pts[-1][1]==pts[-1][2] and pts[-1][0]>40 and pts[-1][1:]==next((x[1:] for x in pts if x[0]==40),None):
        pts = [x for x in pts if x[0]<=40]+[(pts[-1][0],*final)]
        note = 'Za podaljšek je na voljo samo končni rezultat.'
    else:
        return
    if len(pts)<8 or pts[-1][1:]!=final or any(any(a>b for a,b in zip(x,y)) for x,y in zip(pts,pts[1:])):
        return
    return dict(note=note, rows=[dict(minute=t,score1=a,score2=b) for t,a,b in pts])


def poster(file, m, league, score):
    files.add(file)
    img = Image.new('RGB',(1200,630),'#10141c')
    pen = ImageDraw.Draw(img)
    for r in (290,335,385):
        pen.ellipse((1110-r,320-r,1110+r,320+r),outline='#273040',width=4)
    pen.rectangle((0,0,20,630),fill='#ff7536')
    def line(x,y,label,size,width,color='#ffffff',anchor='lm'):
        while size>24:
            font = ImageFont.truetype(FONT,size)
            if pen.textlength(label,font=font)<=width:
                break
            size-=3
        pen.text((x,y),label,font=font,fill=color,anchor=anchor)
    line(65,75,league.upper()+'    /    '+str(m.get('round') or '–')+'. KOLO',46,1000,'#ff8748')
    for i,k in enumerate(['firstTeam','secondTeam']):
        y = 230+i*154
        line(65,y,m[k+'Name'].strip(),100,830)
        line(1125,y,str(m[k+'Score']) if score else '–',138,210,'#ff8748' if score and m[k+'Score']==max(m['firstTeamScore'],m['secondTeamScore']) else '#ffffff','rm')
    line(65,555,when(m)+'   •   '+(m.get('sportHallName') or 'Slovenska košarka'),40,1070,'#c6cede')
    img.save(ROOT/file,'JPEG',quality=84,optimize=True)


def page(name,title,sub,body,route='',image='../../og-image.png'):
    url=BASE+'data/strani/'+name
    urls.append(url)
    img=BASE+('og-image.png' if image.startswith('..') else 'data/strani/'+image)
    title=esc(title+' | Slovenska košarka')
    sub=esc(sub)
    save(name, f"""<!doctype html><html lang="sl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title}</title><meta name="description" content="{sub}"><link rel="canonical" href="{url}">
<meta property="og:url" content="{url}"><meta property="og:title" content="{title}"><meta property="og:description" content="{sub}"><meta property="og:image" content="{img}"><meta property="og:type" content="website"><meta name="twitter:card" content="summary_large_image">
<link rel="stylesheet" href="../../assets/fonts/fonts.css"><link rel="stylesheet" href="../../assets/imenik.css">
<body><nav><a href="../../">Slovenska košarka</a><a href="index.html">Imenik ↗</a></nav><main>
<header><small>{esc(league)} · {season}</small><h1>{title.split(' | ')[0]}</h1><p>{sub}</p>
<a class="cta" href="../../{esc(route)}">Odpri {('podrobnosti' if route else 'rezultate')} →</a></header>{body}</main>
<footer>Vir podatkov je KZS · Blaž Erčulj</footer></body></html>""")


def link(url, label, value='↗'):
    return f'<a class="item" href="{url}"><span>{esc(label)}</span><b>{esc(value)}</b></a>'


def matchlink(m):
    return link(f"{lg}-tekma-{m['id']}.html", m['firstTeamName']+' – '+m['secondTeamName'],
                result(m) if m['status']=='FINISHED' else when(m))


def result(m):
    return f"{m['firstTeamScore']} : {m['secondTeamScore']}" if m['status']=='FINISHED' else when(m)


def club(t):
    return f'{lg}-ekipa-{clubs[t]}.html'


index=''
calendar=[]
for lg,league in [('liga1','Liga OTP banka'),('liga2','2. SKL'),('liga3','3. SKL')]:
    data = read(lg+'_stats')
    sid = data['seasonId']
    season = f'{sid+1999}/{(sid+2000)%100:02}'
    players = read(lg+'_pregled')['players']
    matches = sorted(data['allMatches'],key=lambda x:x['dateTime'])
    pbp=read(lg+'_pbp')['pbp']
    clubs={}
    fixes={}
    jerseys={}
    for m in matches:
        for t in ['firstTeam','secondTeam']:
            clubs[m[t+'Name']]=m[t+'TeamId']
        calendar.append({**{k:m.get(k) for k in ('id','dateTime','status','firstTeamName','secondTeamName','firstTeamScore','secondTeamScore','streams','sportHallName')},'lg':lg})
        if m['status']=='FINISHED':
            mid=str(m['id'])
            box=data['matchStats'].get(mid,{})
            for side in ['firstTeam','secondTeam']:
                for p in box.get(side,{}).get('playerStats',[]):
                    if str(p.get('jerseyNumber')).isdigit():
                        jerseys[str(p['playerId'])]=[m['id'],str(p['jerseyNumber'])]
            try:
                fix=recover(m,box.get('scoreChanges') or [],pbp.get(mid,[]))
            except (TypeError, KeyError, ValueError):
                fix=None
            if fix:
                fixes[mid]=fix
    print(lg,len(matches),len(players),'popravki',list(fixes),'dresi',len(jerseys))
    save(lg+'.json',json.dumps(dict(seasonId=sid,fixes=fixes,jerseys=jerseys),ensure_ascii=False,separators=(',',':')))
    index+=f'<h2>{league}</h2>'
    for t in sorted(clubs):
        index+=link(club(t),t)
        games=[m for m in matches if t in (m['firstTeamName'],m['secondTeamName'])]
        done=[m for m in games if m['status']=='FINISHED']
        w=sum((m['firstTeamName']==t)==(m['firstTeamScore']>m['secondTeamScore']) for m in done)
        roster=sorted([p for p in players if p['team'].strip()==t.strip()],key=lambda p:-p['toc'])
        body='<h2>Igralci · točke</h2>'+''.join(link(f"{lg}-igralec-{p['pid']}.html",p['name'],p['toc']) for p in roster)
        body+='<h2>Tekme</h2>'+''.join(map(matchlink,games))
        page(club(t),t+' · '+league,f'{season} · Zmage {w} · Porazi {len(done)-w} · Rezultati, igralci in razpored.',body,f'#/{lg}/ekipa/'+quote(t,safe=''))
    combined={}
    for entry in players:
        pid=entry['pid']
        if pid not in combined:
            combined[pid]=dict(entry)
        else:
            combined[pid]['team']+=' / '+entry['team']
            for field in ('T','toc','fg3m','ftm'):
                combined[pid][field]+=entry[field]
    for pid,p in combined.items():
        team=next((x for x in clubs if x.strip()==p['team'].strip()),None)
        body=''.join(link(club(t),t) for t in clubs if t.strip() in [n.strip() for n in p['team'].split(' / ')])
        body+='<h2>Seštevek sezone</h2>'+''.join(f'<p>{label} <strong>{p[key]}</strong></p>' for label,key in [('Točke','toc'),('Zadete trojke','fg3m'),('Zadeti prosti meti','ftm')])
        if team:
            body+='<h2>Zadnje tekme ekipe</h2>'
            body+=''.join([matchlink(m) for m in matches[::-1] if m['status']=='FINISHED' and team in (m['firstTeamName'],m['secondTeamName'])][:5])
        sub=f"{p['team']} · {season} · Nastopi {p['T']} · {p['toc']/max(1,p['T']):.1f} točk na tekmo".replace('.',',')
        page(f'{lg}-igralec-{pid}.html',p['name']+' · '+league,sub,body,f'#/{lg}/igralec/{pid}')
    for m in matches:
        stem=f"{lg}-tekma-{m['id']}"
        a,b=m['firstTeamName'],m['secondTeamName']
        sub=league+' · '+when(m)+' · '+(m.get('sportHallName') or 'Dvorana še ni znana')
        body='<h2>Ekipi</h2>'+link(club(a),a)+link(club(b),b)
        poster(stem+'.jpg',m,league,m['status']=='FINISHED')
        page(stem+'.html',f'{a} – {b} · {result(m)}',sub,body,f"#/{lg}/tekma/{m['id']}",stem+'.jpg')

league='Vse tri lige'
page('index.html','Klubi, igralci in tekme','Izberi klub za razpored, rezultate in profile igralcev.',index)
save('dan.json',json.dumps(dict(seasonId=sid,matches=calendar),ensure_ascii=False,separators=(',',':')))
save('sitemap.xml','<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'+''.join(f'<url><loc>{u}</loc></url>\n' for u in sorted(set(urls)))+'</urlset>')
for old in ROOT.iterdir():
    if old.name not in files and old.name.startswith(('liga1-','liga2-','liga3-')) and old.suffix in ('.html','.jpg'):
        old.unlink()
