// Predstavitev sezone. Vir so isti zapisniki kot za Pregled in podrobnosti tekem.
const Court=(()=>{
  const el=id=>document.getElementById(id);
  const esc=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const fmt=n=>n.toLocaleString('sl-SI',{maximumFractionDigits:1});
  const shortDate=d=>new Date(d).toLocaleDateString('sl-SI',{day:'numeric',month:'numeric'});
  const byTime=(a,b)=>Date.parse(a.dateTime)-Date.parse(b.dateTime);
  const phase=m=>m.competitions?.[0]?.competitionPhaseName||'Redni del';
  const reg=m=>phase(m)==='Redni del';
  const done=m=>m.status==='FINISHED';
  const teams=m=>[m.firstTeamName,m.secondTeamName];
  const winner=m=>teams(m)[Number(m.secondTeamScore>m.firstTeamScore)];
  const result=m=>m.firstTeamScore+' : '+m.secondTeamScore;
  const norm=t=>normalizeTeamName(t||'').trim();
  const involves=(m,t)=>teams(m).some(x=>norm(x)===norm(t));
  const other=(m,t)=>norm(m.firstTeamName)===norm(t)?m.secondTeamName:m.firstTeamName;
  const match=id=>allMatches.find(m=>m.id===+id);
  const signed=x=>(x>0?'+':'')+fmt(x);
  const motion=()=>!matchMedia('(prefers-reduced-motion: reduce)').matches;
  const player=id=>getLeaguePlayers().find(p=>p[F.pid]===+id);
  const makeMap=()=>new Map(allMatches.filter(done).map(m=>[m.id,m]));
  function games(pid,map=makeMap()){
    return (playerGameLog[pid]||[]).filter(g=>map.has(g.matchId)).map(g=>({...g,m:map.get(g.matchId)})).sort((a,b)=>byTime(a.m,b.m));
  }
  function line(m){
    if(!done(m))return [];
    const raw=Portal.fix(m.id)?.rows||matchStatsCache[m.id]?.scoreChanges||[],last=raw.at(-1);
    if(raw.length<2||last.score1!==m.firstTeamScore||last.score2!==m.secondTeamScore)return [];
    const rows=[{minute:0,score1:0,score2:0}];
    for(const x of raw){
      const prev=rows.at(-1);
      if(![x.minute,x.score1,x.score2].every(Number.isFinite)||x.minute<prev.minute||x.score1<prev.score1||x.score2<prev.score2)return [];
      if(prev.minute===x.minute)rows.pop();
      rows.push(x);
    }
    return rows.length>1?rows:[];
  }
  function turning(m,points=line(m)){
    if(!points.length||m.firstTeamScore===m.secondTeamScore)return null;
    const sign=m.firstTeamScore>m.secondTeamScore?1:-1;
    const diffs=points.map(x=>sign*(x.score1-x.score2)),min=Math.min(...diffs),idx=diffs.indexOf(min);
    const lead=diffs.findLastIndex(d=>d<=0)+1;
    return {points,diffs,idx,lead,down:-min,team:winner(m)};
  }
  let ticker;
  function stop(){
    clearInterval(ticker);ticker=null;
    const btn=el('ct-play');if(btn)btn.textContent='▶ Predvajaj';
  }
  function replay(m){
    const t=turning(m);if(!t)return done(m)?`<p id="pl-repair" data-mid="${m.id}" class="ct-meta">Minutni potek ni dovolj zanesljiv za predvajanje.</p>`:'';
    const {points,diffs,idx,lead,down,team}=t;
    const mx=Math.max(1,...diffs.map(Math.abs));
    const pick=(i,label)=>`<button onclick="Court.seek(${i})">${label} · ${points[i].minute}′</button>`;
    const max=diffs.indexOf(Math.max(...diffs));
    return `<section class="ct-panel ct-replay" id="ct-replay" data-mid="${m.id}">
      ${Portal.fix(m.id)?`<p class="ct-meta">${esc(Portal.fix(m.id).note)}</p>`:''}<div class="ct-row"><h2>Potek tekme</h2><span class="ct-meta" id="ct-minute">Konec tekme</span></div>
      <div class="ct-scoreline"><b>${esc(m.firstTeamName)}</b><strong id="ct-score">${result(m)}</strong><b>${esc(m.secondTeamName)}</b></div>
      <div class="ct-row ct-meta"><span>Razlika · ${esc(team)}</span><b id="ct-diff">${signed(diffs.at(-1))}</b></div>
      <div class="ct-plot" aria-hidden="true">${diffs.map((d,i)=>`<i data-i="${i}"><em style="top:${50-Math.max(0,d)*47/mx}%;height:${Math.max(.7,Math.abs(d)*47/mx)}%;background:var(--${d<0?'ct-blue':'acc'})"></em></i>`).join('')}</div>
      <div class="ct-row ct-controls"><button id="ct-play" onclick="Court.play()">▶ Predvajaj</button>
      <input type="range" min="0" max="${points.length-1}" value="${points.length-1}" aria-label="Minuta tekme" id="ct-seek" oninput="Court.seek(+this.value)"></div>
      <div class="ct-chips">${down?pick(idx,'Zaostanek −'+down):''}${lead>0&&points[lead]?pick(lead,'Odločilno vodstvo'):''}${pick(max,'Največ +'+diffs[max])}</div>
    </section>`;
  }
  function seek(i,auto=false){
    if(!auto)stop();
    const box=el('ct-replay');if(!box)return stop();
    const m=match(box.dataset.mid),t=m&&turning(m);if(!t?.points[i])return stop();
    const x=t.points[i],end=i===t.points.length-1;
    el('ct-minute').textContent=end?'Konec tekme':x.minute+'. minuta';
    el('ct-score').textContent=x.score1+' : '+x.score2;
    el('ct-diff').textContent=signed(t.diffs[i]);
    el('ct-seek').value=i;el('ct-seek').setAttribute('aria-valuetext',x.minute+'. minuta, '+el('ct-score').textContent);
    box.querySelectorAll('.ct-plot i').forEach((b,j)=>{b.classList.toggle('dim',j>i);b.classList.toggle('current',i===j)});
    if(end)stop();
  }
  function play(){
    if(ticker)return stop();
    const input=el('ct-seek');if(!input)return;
    let i=+input.value;if(i===+input.max)i=0;
    seek(i,true);el('ct-play').textContent='Ⅱ Ustavi';
    ticker=setInterval(()=>seek(++i,true),240);
  }

  // Primerjamo le nastope, za katere obstaja zapisnik. Tretja liga beleži omejen nabor.
  function performances(list){
    const map=new Map(list.map(m=>[m.id,m])),rows=[];
    for(const p of getLeaguePlayers()){
      for(const g of games(p[F.pid],map)){
        const v=leagueHasFullStats()?gameScore(g):g.pts;
        rows.push({p,g,value:v*(norm(winner(g.m))===norm(g.team)?1.1:1)});
      }
    }
    return rows.sort((a,b)=>b.value-a.value||b.g.pts-a.g.pts);
  }
  let selected=[],countdown;
  function stories(list){
    selected=list.filter(done);
    if(!selected.length||!Object.keys(matchStatsCache).length)return '';
    const label=getRoundLabel(selected[0]),map=makeMap(),cards=[];
    const card=(tag,title,sub,id,kind='match')=>cards.push(`<button class="ct-story" onclick="${kind==='player'?'openPlayerByPid':'SKL.match'}(${+id})"><span class="ct-kicker">${esc(tag)} ↗</span><strong>${esc(title)}</strong><small>${esc(sub)}</small></button>`);
    const comeback=selected.filter(m=>!Portal.fix(m.id)).map(m=>({m,t:turning(m)})).filter(a=>a.t?.down>=5).sort((a,b)=>b.t.down-a.t.down)[0];
    if(comeback){
      const {m,t}=comeback;
      card('Preobrat',t.team+' · od −'+t.down+' do zmage',t.points[t.idx].minute+'. minuta · '+teams(m).join(' – ')+' · '+result(m),m.id);
    }
    const rows=performances(selected),star=[...rows].sort((a,b)=>b.g.pts-a.g.pts)[0];
    if(star){
      const {p,g}=star,prev=games(p[F.pid],map).filter(x=>byTime(x.m,g.m)<0);
      const record=prev.length>=2&&g.pts>Math.max(...prev.map(x=>x.pts));
      card(record?'Osebni rekord sezone':'Največ točk',p[F.name]+' · '+g.pts+' točk',teams(g.m).join(' – ')+' · '+result(g.m),p[F.pid],'player');
    }
    const regular=allMatches.filter(m=>done(m)&&reg(m)).sort(byTime);
    const streaks=[],upsets=[];
    for(const m of selected.filter(reg)){
      const team=winner(m),rival=other(m,team);
      const prior=regular.filter(x=>byTime(x,m)<0);
      const form=t=>prior.filter(x=>involves(x,t)).map(x=>norm(winner(x))===norm(t));
      const a=form(team),b=form(rival);
      const wins=a.length-a.lastIndexOf(false);
      if(wins>=3)streaks.push({wins,team,m});
      const gap=b.filter(Boolean).length/b.length-a.filter(Boolean).length/a.length;
      if(Math.min(a.length,b.length)>=3&&gap>=.25)upsets.push({gap,team,rival,m});
    }
    const upset=upsets.sort((a,b)=>b.gap-a.gap)[0];
    if(upset)card('Presenečenje',upset.team+' · zmaga '+Math.max(upset.m.firstTeamScore,upset.m.secondTeamScore)+' : '+Math.min(upset.m.firstTeamScore,upset.m.secondTeamScore),upset.rival+' · pred tekmo za '+Math.round(upset.gap*100)+' odstotnih točk višji delež zmag',upset.m.id);
    const run=streaks.sort((a,b)=>b.wins-a.wins)[0];
    if(run)card('Zmagovalni niz',run.team+' · '+run.wins+'. zaporedna zmaga',teams(run.m).join(' – ')+' · '+result(run.m),run.m.id);
    const close=[...selected].sort((a,b)=>Math.abs(a.firstTeamScore-a.secondTeamScore)-Math.abs(b.firstTeamScore-b.secondTeamScore))[0];
    if(close&&close.id!==comeback?.m.id)card('Najtesnejši izid',teams(close).join(' – '),result(close)+' · '+shortDate(close.dateTime),close.id);
    return `<div class="ct-row ct-stories-head"><h2>Zgodbe kroga</h2><span class="ct-meta">${esc(label)} · ${nTekem(selected.length)}</span></div>
    <div class="ct-stories">${cards.slice(0,3).join('')}</div>
    ${rows.length?`<div class="ct-row ct-reveal"><button onclick="Court.reveal()">★ Razkrij igralca kroga</button><button onclick="Studio.open('five')">Deli peterko ↗</button></div>`:''}`;
  }
  function reveal(){
    const row=performances(selected)[0];if(!row)return;
    const {p,g}=row;
    const show=()=>{clearInterval(countdown);el('ct-pop-body').innerHTML=`<div class="ct-award"><span class="ct-kicker">MVP · ${esc(getRoundLabel(g.m))}</span>
    <div class="ct-hero-photo">${SKL.photo(p)}</div><h2>${esc(p[F.name])}</h2><p>${esc(g.team)}</p>
    <strong>${g.pts} točk${leagueHasFullStats()?' · '+g.reb+' sk. · '+g.ast+' pod.':''}</strong>
    <p class="ct-meta">${leagueHasFullStats()?'Game Score':'Točke'} · 10 % dodatka za zmago</p>
    <button class="ct-btn" onclick="Court.close();openPlayerByPid(${+p[F.pid]})">Profil igralca →</button></div>`};
    popup('Igralec kroga','<div class="ct-award"><strong id="ct-count">3</strong><button class="ct-btn" id="ct-skip">Preskoči</button></div>');
    if(!motion())return show();
    el('ct-skip').onclick=show;
    let n=3;countdown=setInterval(()=>{if(--n)el('ct-count').textContent=n;else show()},480);
  }
  function popup(title,body){
    stop();
    clearInterval(countdown);
    const d=el('ct-pop');el('ct-pop-title').textContent=title;el('ct-pop-body').innerHTML=body;
    if(!d.open)d.showModal();
    d.scrollTop=0;document.documentElement.classList.add('ct-lock');
  }
  function close(){el('ct-pop').close()}
  function closed(){
    if(el('ct-pop').open)return;
    clearInterval(countdown);document.documentElement.classList.remove('ct-lock');
    Studio.cancel();el('ct-pop-body').replaceChildren();
  }
  function round(list){const box=el('ct-stories');if(box)box.innerHTML=stories(list)}


  function profile(p){
    const id=p[F.pid],map=makeMap(),log=games(id,map);
    if(!log.length)return '';
    const n=log.length,last=log.slice(-5),total=log.reduce((a,g)=>a+g.pts,0);
    const avg=(arr,k)=>arr.reduce((a,g)=>a+g[k],0)/arr.length;
    const goal=(Math.floor(total/100)+1)*100,full=leagueHasFullStats();
    const cats=full?[['pts','Točke'],['reb','Skoki'],['ast','Podaje'],['efe','EFE']]:[['pts','Točke']];
    const recent=cats.map(([k,label])=>{
      const a=avg(last,k),b=avg(log,k);
      return `<div class="ct-stat"><small>${label}</small><strong>${fmt(a)}</strong><small>${fmt(b)} sez.</small></div>`;
    }).join('');
    const best=[...log].sort((a,b)=>b.pts-a.pts);
    const records=cats.map(([k,label])=>{
      const g=log.reduce((a,b)=>b[k]>a[k]?b:a);
      return `<button class="ct-list" onclick="SKL.fromPlayer(${g.matchId})"><b>${label} · ${g[k]}</b><span>${shortDate(g.m.dateTime)} · ${esc(other(g.m,g.team))} ↗</span></button>`;
    }).join('');
    const rivals=new Map();
    for(const g of best){const team=other(g.m,g.team);if(!rivals.has(team))rivals.set(team,g)}
    const ranked=getLeaguePlayers().filter(x=>x[F.T]>=3);
    const stats=full?['toc','nap','obr','pod','fg3m','sto','blk']:['toc','fg2m','fg3m','ftm'];
    const vec=x=>stats.map(k=>(x[F[k]]||0)/Math.max(x[F.T],1));
    const pool=ranked.map(x=>({x,v:vec(x)}));
    const maxes=stats.map((_,i)=>Math.max(1,...pool.map(r=>r.v[i])));
    const own=vec(p);
    const similar=pool.filter(r=>r.x[F.pid]!==id).map(r=>({...r,dist:r.v.reduce((s,v,i)=>s+((v-own[i])/maxes[i])**2,0)})).sort((a,b)=>a.dist-b.dist).slice(0,3);
    const pctRank=pool.length?Math.round(100*pool.filter(r=>r.v[0]<own[0]).length/pool.length):0;
    return `<section class="ct-panel ct-insight"><div class="ct-row"><h2>Forma · zadnjih ${last.length}</h2><span class="ct-meta">Na tekmo</span></div>
      <div class="ct-metrics">${recent}</div>
      <div class="ct-row ct-meta"><span>${total} točk v sezoni</span><b>Do ${goal} še ${goal-total}</b></div>
      <div class="ct-track"><i style="width:${100*total/goal}%"></i></div>
      ${_playerPhase==='all'&&n>=3&&pool.length>1?`<p>Po točkah na tekmo presega <b>${pctRank} %</b> igralcev z vsaj tremi nastopi v ligi.</p>`:''}
      <details><summary>Osebni rekordi sezone</summary>${records}
        <button class="ct-btn" onclick="Studio.open('record',${id})">Deli strelski rekord ↗</button></details>
      <details><summary>Najboljši nastopi po nasprotnikih</summary>${[...rivals].map(([t,g])=>`<button class="ct-list" onclick="SKL.fromPlayer(${g.matchId})"><b>${esc(t)}</b><span>${shortDate(g.m.dateTime)} · ${g.pts} točk ↗</span></button>`).join('')}</details>
      ${n>=3&&similar.length?`<details><summary>Podobni igralci</summary><p class="ct-meta">Podobnost po povprečju na tekmo · ${full?'točke, skoki, podaje, trojke, ukradene žoge in blokade':'točke in zadeti meti za eno, dve in tri točke'}</p>
      ${similar.map(({x,v})=>`<button class="ct-list" onclick="openPlayerByPid(${x[F.pid]})"><b>${esc(x[F.name])}</b><span>${fmt(v[0])} tč/tekmo ↗</span></button>`).join('')}</details>`:''}
      <div id="ct-years"></div></section>`;
  }
  const snapshots=new Map();
  async function snapshot(lg,sid,renew=false){
    const url=seasonFileUrl(lg+'_pregled',sid);
    if(!snapshots.has(url)||renew){
      const p=fetch(url,{cache:'no-cache'}).then(r=>r.ok?r.json():null).catch(()=>null);
      snapshots.set(url,p);
      p.then(d=>{if(!d&&snapshots.get(url)===p)snapshots.delete(url)});
    }
    return snapshots.get(url);
  }
  async function years(p){
    const target=el('ct-years'),lg=currentLeague,sid=_currentSeason;
    if(!target)return;
    const ids=[...new Set([...Object.keys(await loadSeasonsManifest()).map(Number),SEASON_ID,sid])].sort((a,b)=>a-b);
    const data=await Promise.all(ids.map(async s=>{
      const gs=s===sid?games(p[F.pid]):(await snapshot(lg,s))?.gamelog?.[p[F.pid]];
      if(!gs?.length)return null;
      return {s,n:gs.length,v:gs.reduce((a,g)=>a+g.pts,0)/gs.length};
    }));
    const rows=data.filter(Boolean);if(!target.isConnected||rows.length<2)return;
    const max=Math.max(1,...rows.map(r=>r.v));
    target.innerHTML=`<h3>Točke na tekmo skozi sezone · ${esc(getLg().short)}</h3>${rows.map(r=>`<div class="ct-year"><span>${esc(seasonLabel(r.s))} · ${nTekem(r.n)}</span><div class="ct-track"><i style="width:${100*r.v/max}%"></i></div><b>${fmt(r.v)}</b></div>`).join('')}`;
  }
  function preview(m){
    const [a,b]=teams(m),x=predictWinProb(a,b),past=allMatches.filter(g=>done(g)&&byTime(g,m)<0).sort(byTime);
    const h=past.filter(g=>involves(g,a)&&involves(g,b)).reverse().slice(0,5);
    const sides=teams(m).map(team=>{
      const ms=past.filter(g=>involves(g,team));
      const form=ms.slice(-5).map(g=>{const w=norm(winner(g))===norm(team);return `<span class="form-dot ${w?'w':'l'}">${w?'Z':'P'}</span>`}).join('');
      const total=ms.reduce((r,g)=>{const home=norm(g.firstTeamName)===norm(team);return [r[0]+(home?g.firstTeamScore:g.secondTeamScore),r[1]+(home?g.secondTeamScore:g.firstTeamScore)]},[0,0]);
      const lead=P.filter(p=>norm(p[F.team])===norm(team)&&p[F.T]>=Math.min(3,Math.max(ms.length,1))).sort((a,b)=>b[F.toc]/b[F.T]-a[F.toc]/a[F.T])[0];
      return {team,form,lead,for:ms.length?fmt(total[0]/ms.length):'–',against:ms.length?fmt(total[1]/ms.length):'–'};
    });
    const row=(text,l,r)=>`<div class="ct-duel"><b>${l}</b><span>${text}</span><b>${r}</b></div>`;
    const accuracy=typeof _tocnost!=='undefined'&&_tocnost;
    return `<div class="ct-panel ct-preview">
      <div class="ct-row"><h2>Pred tekmo</h2>${calendarButton(m)}</div>
      <div class="ct-duel ct-odds"><strong>${x.p1} %</strong><span>Možnost zmage</span><strong>${x.p2} %</strong></div>
      <div class="ct-track"><i style="width:${x.p1}%"></i></div>
      ${row('Forma',sides[0].form||'–',sides[1].form||'–')}
      ${row('Dosežene / tekmo',sides[0].for,sides[1].for)}
      ${row('Prejete / tekmo',sides[0].against,sides[1].against)}
      ${row('Elo',x.e1,x.e2)}
      <p class="ct-meta">${x.blended?'Elo in moč postav':'Elo'} · upoštevana prednost domačega igrišča.${accuracy?.tekem?' Preizkus modela na '+accuracy.tekem+' tekmah vseh lig · '+fmt(accuracy.zadetost)+' % pravilnih napovedi.':''}</p>
      ${sides.every(t=>t.lead)?`<h3>Dvoboj strelcev</h3><div class="ct-versus">${sides.map(({team,lead:p})=>`<button onclick="openPlayerByPid(${p[F.pid]})">${SKL.photo(p,true)}<b>${esc(p[F.name])}</b><small>${esc(team)}</small><strong>${fmt(p[F.toc]/p[F.T])} tč/tekmo</strong></button>`).join('')}</div>`:''}
      <h3>Medsebojne tekme v sezoni</h3>${h.map(g=>`<button class="ct-list" onclick="SKL.match(${g.id})"><span>${shortDate(g.dateTime)} · ${esc(teams(g).join(' – '))}</span><b>${result(g)} ↗</b></button>`).join('')||'<p class="ct-meta">V tej sezoni se še nista srečala.</p>'}
    </div>`;
  }
  function calendarButton(m){
    if(done(m)||m.status==='LIVE'||Date.parse(m.dateTime)<=Date.now())return '';
    return uraTekme(m.dateTime)?`<button class="ct-btn" onclick="Court.calendar(${m.id})">+ Koledar</button>`:'<span class="ct-meta">Ura še ni znana</span>';
  }
  function calendar(id){
    const m=match(id);if(!m||!calendarButton(m)||!uraTekme(m.dateTime))return;
    const date=d=>new Date(d).toISOString().replace(/[-:]/g,'').slice(0,15)+'Z';
    const clean=t=>String(t||'').replace(/\\/g,'\\\\').replace(/\r?\n/g,'\\n').replace(/[,;]/g,'\\$&');
    const text=clean(teams(m).join(' – ')),start=Date.parse(m.dateTime);
    const lines=['BEGIN:VCALENDAR','VERSION:2.0','PRODID:-//Slovenska kosarka//SKL//SL','BEGIN:VEVENT','UID:skl-'+id+'@blazerculj-max.github.io','DTSTAMP:'+date(Date.now()),'DTSTART:'+date(start),'DURATION:PT2H','SUMMARY:'+text,'LOCATION:'+clean(m.sportHallName),'URL:'+location.href.split('#')[0]+'#/'+currentLeague+'/tekma/'+id,'BEGIN:VALARM','TRIGGER:-PT30M','ACTION:DISPLAY','DESCRIPTION:'+text,'END:VALARM','END:VEVENT','END:VCALENDAR',''];
    const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([lines.join('\r\n')],{type:'text/calendar;charset=utf-8'}));a.download='SKL-'+id+'.ics';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),30000);
    toast('Koledar · opomnik 30 minut pred tekmo','✓');
  }


  // Izbire ostanejo na napravi. Podatke drugih lig beremo le za shranjene izbire.
  let saved=[],alerts=false,searchItems=[],watched=new Map(),seq=0;
  try{
    const items=JSON.parse(localStorage.getItem('skl-saved')||'[]');
    if(Array.isArray(items))saved=items.filter(x=>x&&/^liga[123]$/.test(x.lg)&&['team','player'].includes(x.kind)&&typeof x.name==='string'&&(x.kind==='team'||Number.isInteger(x.id)));
    alerts=localStorage.getItem('skl-alerts')==='on';
  }catch{}
  const key=f=>JSON.stringify([f.lg,f.kind,f.id]);
  const has=f=>saved.some(x=>key(x)===key(f));
  function item(kind,id,name){
    return {lg:currentLeague,kind,id:kind==='team'?norm(id):+id,name:name||String(id)};
  }
  function star(f){
    const checked=has(f);
    return `<button type="button" class="ct-btn ct-star" aria-pressed="${checked}" data-fav="${esc(JSON.stringify(f))}" onclick="Court.toggle(this)">${checked?'★ Spremljam':'☆ Spremljaj'}</button>`;
  }
  const teamStar=t=>star(item('team',t));
  const playerStar=p=>star(item('player',p[F.pid],p[F.name]));
  function count(){
    el('ct-my').innerHTML=`<span aria-hidden="true">${saved.length?'★':'☆'}</span><span class="ct-my-label">Moji</span>${saved.length?' '+saved.length:''}`;
    el('ct-my').setAttribute('aria-label','Moji klubi in igralci · '+saved.length);
  }
  function toggle(b){
    const f=JSON.parse(b.dataset.fav),remove=has(f);
    saved=remove?saved.filter(x=>key(x)!==key(f)):[...saved,f];
    try{localStorage.setItem('skl-saved',JSON.stringify(saved))}catch{toast('Izbira velja do zaprtja strani','☆')}
    if(!saved.length)setAlerts(false);
    document.querySelectorAll('.ct-star').forEach(x=>{if(key(JSON.parse(x.dataset.fav))===key(f))x.outerHTML=star(f)});
    count();refresh();search();
    if(!el('ct-pop').open)toast(remove?'Odstranjeno iz Mojih':'Dodano med Moje',remove?'☆':'★');
  }
  function search(){
    if(!el('ct-find'))return;
    const clean=t=>t.toLocaleLowerCase('sl').normalize('NFD').replace(/\p{Diacritic}/gu,'');
    const q=clean(el('ct-find').value.trim());
    el('ct-results').innerHTML=searchItems.filter(f=>!has(f)&&(!q?f.kind==='team':clean(f.name).includes(q))).slice(0,q?12:4)
      .map(f=>`<div class="ct-row ct-choice"><b>${esc(f.name)}</b>${star(f)}</div>`).join('')||(q?'<p class="ct-meta">Ni novih zadetkov v tej ligi.</p>':'');
  }
  function mine(){
    if(!window._fullDataLoaded&&_nalaganje){_nalaganje.p.then(()=>{if(window._fullDataLoaded)mine()});return}
    searchItems=[...new Set(allMatches.flatMap(teams).filter(Boolean).map(norm))].sort().map(t=>item('team',t));
    for(const p of getLeaguePlayers())searchItems.push(item('player',p[F.pid],p[F.name]));
    popup('Moji klubi in igralci',`<label class="ct-search">Dodaj iz lige · ${esc(getLg().name)}
      <input type="search" placeholder="Poišči klub ali igralca" id="ct-find" oninput="Court.search()"></label><div id="ct-results"></div>
      <h3>Spremljam · vse lige</h3><div id="ct-saved"></div>
      <section class="ct-alerts"><div class="ct-row"><b>Obvestila o rezultatih</b><button class="ct-btn" id="ct-alert" onclick="Court.alertToggle()"></button></div>
      <p class="ct-meta" id="ct-help"></p></section><p class="ct-meta">Izbira je shranjena v tem brskalniku. Za dodajanje iz druge lige preklopi ligo.</p>`);
    search();refresh();
  }
  function standing(ms,t,official){
    const list=ms.filter(m=>done(m)&&reg(m)).sort(byTime);
    if(!list.length)return '';
    const group=m=>m.competitions?.[0]?.competitionPhaseGroupName||'';
    const g=group(list.find(m=>involves(m,t))||{});
    const same=list.filter(m=>group(m)===g),rd=Math.max(...same.map(m=>m.round));
    const rank=(arr,current)=>{
      const rows=computeTeamStats(arr,'Redni del').sort((a,b)=>(2*b.W+b.L)-(2*a.W+a.L)||((current&&official?.[a.name]&&official?.[b.name])?official[a.name]-official[b.name]:(b.ptsFor-b.ptsAga)-(a.ptsFor-a.ptsAga))||b.ptsFor-a.ptsFor);
      return rows.findIndex(x=>norm(x.name)===norm(t))+1;
    };
    const pos=rank(same,true),prev=rank(same.filter(m=>m.round<rd),false);
    return pos?`${pos}. mesto ${esc(g)}${prev&&pos!==prev?' · '+(prev>pos?'↑':'↓')+Math.abs(prev-pos)+' glede na prejšnji krog':''}`:'';
  }
  function card(f,data,index){
    const ms=data?.matches||[],gs=data?.gamelog?.[f.id]||[],byId=new Map(ms.map(m=>[m.id,m]));
    const logs=gs.filter(g=>byId.has(g.matchId)&&done(byId.get(g.matchId))).sort((a,b)=>byTime(byId.get(a.matchId),byId.get(b.matchId)));
    const team=f.kind==='team'?f.id:logs.at(-1)?.team;
    const fixtures=team?ms.filter(m=>involves(m,team)).sort(byTime):[];
    const latest=fixtures.filter(done).at(-1),next=fixtures.find(m=>m.status==='LIVE'||(!done(m)&&Date.parse(m.dateTime)>Date.now()));
    const record=logs.length>1&&logs.at(-1).pts>Math.max(...logs.slice(0,-1).map(g=>g.pts));
    const follow=f.kind==='player'?logs.slice(-3).map(g=>g.pts).join(' · ')+' tč'+(record?' · nov rekord sezone':''):standing(ms,team,data?.uradnaLestvica?.['Redni del']);
    const game=m=>`<button class="ct-list" onclick="Court.visit(${index},${m.id})"><span>${esc(teams(m).join(' – '))}</span><b>${done(m)?result(m):m.status==='LIVE'?'V živo · '+result(m):esc(datumTekme(m.dateTime))} ↗</b></button>`;
    const known=f.kind==='player'?logs.length:fixtures.length;
    return `<div class="ct-saved-item"><div class="ct-row"><button class="ct-name" onclick="Court.visit(${index})" ${known?'':'disabled'}><small>${esc(LEAGUES[f.lg].short)}</small>${esc(f.name)} ${known?'↗':''}</button>${star(f)}</div>
    ${known?`<p class="ct-meta">${f.kind==='player'?'Zadnji nastopi · ':''}${follow}</p>${latest?game(latest):''}${next?game(next):''}`:'<p class="ct-meta">Za izbrano sezono ni podatkov.</p>'}</div>`;
  }
  let feedTimer;
  async function refresh(renew=false){
    const token=++seq,season=_currentSeason,lg=currentLeague;
    const dest=el('ct-saved'),home=el('ct-home');
    count();alertLabel();
    if(!saved.length){
      watched.clear();if(home)home.replaceChildren();
      if(dest)dest.innerHTML='<p class="ct-meta">Označi klub ali igralca z zvezdico.</p>';
      return;
    }
    const leagues=[...new Set(saved.map(f=>f.lg))],data={};
    await Promise.all(leagues.map(async k=>{
      data[k]=k===lg?{matches:allMatches,gamelog:playerGameLog,uradnaLestvica:_uradnaLestvica}:await snapshot(k,season,renew);
    }));
    if(seq!==token||season!==_currentSeason||lg!==currentLeague)return;
    const html=saved.map((f,i)=>card(f,data[f.lg],i)).join('');
    if(dest)dest.innerHTML=html;
    if(home)home.innerHTML=`<div class="ct-row"><h2>Moji</h2><button class="ct-btn" onclick="Court.mine()">Uredi ★</button></div><div class="ct-favgrid">${html}</div>`;
    const tracked=new Map();
    if(alerts&&season===SEASON_ID){
      for(const f of saved){
        const d=data[f.lg];if(!d)continue;
        const t=f.kind==='team'?f.id:d.gamelog?.[f.id]?.filter(g=>d.matches.some(m=>m.id===g.matchId)).sort((a,b)=>byTime(d.matches.find(m=>m.id===a.matchId),d.matches.find(m=>m.id===b.matchId))).at(-1)?.team;
        for(const m of d.matches)if(t&&!done(m)&&involves(m,t)&&Math.abs(Date.parse(m.dateTime)-Date.now())<14400000)tracked.set(m.id,{m,lg:f.lg});
      }
    }
    watched=tracked;
    if(watched.size)subscribeToLiveMatches();
  }
  async function visit(index,id){
    const f=saved[index];if(!f)return;
    if(el('ct-pop').open)close();
    if(_nalaganje)await _nalaganje.p;
    if(_playerPhase!=='all')showTab('pregled');
    if(f.lg!==currentLeague)await switchLeague(f.lg);
    if(id)return SKL.match(id);
    if(f.kind==='player')return openPlayerByPid(f.id);
    const t=allMatches.flatMap(teams).find(t=>norm(t)===f.id);
    if(t)showTeamProfile(t);
  }
  function setAlerts(v){
    alerts=v;try{localStorage.setItem('skl-alerts',v?'on':'off')}catch{}
    alertLabel();if(!v)watched.clear();
  }
  function alertLabel(){
    if(!el('ct-alert'))return;
    el('ct-alert').textContent=alerts?'Izklopi':'Vklopi';el('ct-alert').disabled=!saved.length||_currentSeason!==SEASON_ID;
    const enabled='Notification' in window&&Notification.permission==='granted';
    el('ct-help').textContent=_currentSeason!==SEASON_ID?'Obvestila so na voljo v aktualni sezoni.':!saved.length?'Najprej izberi klub ali igralca.':
      'Začetek, sprememba rezultata in konec tekem spremljanih ekip ob odprti spletki. '+(alerts?(enabled?'Sistemska obvestila so dovoljena.':'Obvestila se pokažejo v spletki. Za sistemska obvestila preveri dovoljenja brskalnika.'):'Odvisno od prenosa rezultatov v živo.');
  }
  async function alertToggle(){
    if(alerts){setAlerts(false);return}
    if(!saved.length||_currentSeason!==SEASON_ID)return;
    try{if('Notification' in window&&Notification.permission==='default')await Notification.requestPermission()}catch{}
    setAlerts(true);refresh();toast('Obvestila so vklopljena','★');
  }
  const seen=new Map();
  async function notify(msg){
    const hit=watched.get(msg.matchId);
    if(!alerts||!hit||_currentSeason!==SEASON_ID||(!msg.started&&!msg.ended))return;
    const {m,lg}=hit;
    if(done(m)&&!seen.has(m.id))return;
    const a=msg.score1??m.firstTeamScore,b=msg.score2??m.secondTeamScore;
    if(a==null||b==null)return;
    const body=(msg.ended?'Konec':'V živo')+' · '+a+' : '+b;
    if(seen.get(m.id)===body)return;
    seen.set(m.id,body);
    const title=teams(m).join(' – '),hash='#/'+lg+'/tekma/'+m.id;
    if(lg!==currentLeague){m.firstTeamScore=a;m.secondTeamScore=b;m.status=msg.ended?'FINISHED':'LIVE'}
    if(!document.hidden||!('Notification' in window)||Notification.permission!=='granted')toast(esc(title)+' · '+esc(body),'★');
    if('Notification' in window&&Notification.permission==='granted'){
      try{
        const reg=await navigator.serviceWorker?.getRegistration();
        const options={body,tag:'skl-'+m.id,data:{hash},icon:new URL('icon-192.png',location.href).href};
        if(reg)await reg.showNotification(title,options);
        else{const n=new Notification(title,options);n.onclick=()=>{window.focus();location.hash=hash;n.close()}}
      }catch{if(document.hidden)toast(esc(title)+' · '+esc(body),'★')}
    }
  }
  function watchedGames(){return [...watched.values()].map(h=>h.m)}
  function init(){
    count();clearInterval(feedTimer);
    feedTimer=setInterval(()=>{if(saved.length&&alerts)refresh(true)},180000);
    if(saved.length)refresh();
  }


  // Premiki so omejeni na spreminjajoče se elemente. Ročni pregled ostane na izbranem krogu.
  function animate(node,frames,ms=230){
    if(node?.animate&&motion())node.animate(frames,{duration:ms,easing:'cubic-bezier(.2,.7,.25,1)'});
  }
  function league(){
    document.body.dataset.league=currentLeague;
    animate(el('tab-pregled'),[{opacity:.6,transform:'translateY(6px)'},{opacity:1,transform:'none'}]);
    animate(el('hdr-title'),[{color:getLg().color},{color:'var(--text)'}],360);
  }
  function score(msg,old){
    for(const [i,v] of [msg.score1,msg.score2].entries()){
      if(v==null||old[i]===v)continue;
      const nodes=[...document.querySelectorAll(`[data-score-id="${+msg.matchId}"] .sk-score b:nth-of-type(${i+1}),#lscore-${+msg.matchId}-${i+1}`)];
      if(liveMatchId===msg.matchId)nodes.push(el('match-overlay').querySelectorAll('.mo-hero-score .sc')[i]);
      nodes.forEach(n=>animate(n,[{transform:'perspective(130px) rotateX(-65deg)',color:'var(--acc)'},{transform:'none',color:'var(--acc)',offset:.6},{transform:'none'}],340));
    }
    if(saved.length)refresh();
  }
  function positions(wrap){
    return new Map([...wrap.querySelectorAll('tbody tr')].map(tr=>[tr.querySelector('.std-team-name')?.textContent,tr.getBoundingClientRect().top]));
  }
  function move(wrap,old){
    if(!motion()||!old.size)return;
    for(const tr of wrap.querySelectorAll('tbody tr')){
      const offset=old.get(tr.querySelector('.std-team-name')?.textContent)-tr.getBoundingClientRect().top;
      if(offset)animate(tr,[{transform:'translateY('+offset+'px)',background:'var(--card2)'},{transform:'none',background:'transparent'}],320);
    }
  }
  let origin=null,start=null;
  document.addEventListener('click',e=>{
    const photo=e.target.closest('.sk-leader,.sk-player,.ct-versus button,.srch-card,.pl-row')?.querySelector('img.sk-plain,.sk-portrait img,.sk-avatar img,.srch-photo');
    origin=photo?{rect:photo.getBoundingClientRect(),at:performance.now()}:null;
  },true);
  function portrait(){
    const photo=el('player-overlay').querySelector('.sk-portrait img');
    if(!photo||!motion())return;
    const r=photo.getBoundingClientRect(),o=origin?.rect;
    if(o&&performance.now()-origin.at<700&&r.width>0){
      const x=o.left+o.width/2-r.left-r.width/2,y=o.top+o.height/2-r.top-r.height/2;
      animate(photo,[{transform:`translate(${x}px,${y}px) scale(${o.width/r.width})`,opacity:.5},{transform:'none',opacity:1}],290);
    }else animate(photo,[{transform:'scale(.82) translateY(9%)',opacity:.25},{transform:'none',opacity:1}],270);
    origin=null;
  }
  document.addEventListener('touchstart',e=>{
    const panel=e.target.closest('#sk-round,#mt-rd-wrap');
    start=panel&&e.touches.length===1&&!e.target.closest('select,input')?{panel,x:e.touches[0].clientX,y:e.touches[0].clientY}:null;
  },{passive:true});
  document.addEventListener('touchend',e=>{
    if(!start)return;
    const {panel,x,y}=start;start=null;
    const dx=e.changedTouches[0].clientX-x,dy=e.changedTouches[0].clientY-y;
    if(e.touches.length||Math.abs(dx)<55||Math.abs(dx)<1.8*Math.abs(dy))return;
    const btn=panel.querySelectorAll('.sk-arrow')[dx<0?1:0];if(!btn||btn.disabled)return;
    btn.click();animate(panel,[{transform:`translateX(${dx<0?12:-12}px)`,opacity:.7},{transform:'none',opacity:1}]);
  },{passive:true});
  function tools(m){
    const t=turning(m);
    if(!done(m))return '';
    const top=performances([m])[0];
    return `<div class="ct-match-actions"><button class="ct-btn" onclick="Studio.open('score',${m.id})">Deli rezultat ↗</button>
    ${top?`<button class="ct-btn" onclick="Studio.open('star',${m.id})">Igralec tekme ↗</button>`:''}
    ${t?.down>0?`<button class="ct-btn" onclick="Studio.open('turn',${m.id})">Preobrat ↗</button>`:''}</div>`;
  }
  return {followed:(lg,m)=>teams(m).some(t=>has({lg,kind:"team",id:norm(t)})),esc,fmt,match,player,games,teams,result,turning,performances,other,selection:()=>selected,
    stories,round,reveal,close,closed,popup,replay,seek,play,stop,tools,profile,years,preview,calendar,teamStar,playerStar,
    mine,toggle,search,refresh,visit,init,alertToggle,watchedGames,notify,league,score,positions,move,portrait};
})();

// Obvestilo, odprto na že aktivni strani, sledi istemu usmerjanju kot deljena povezava.
navigator.serviceWorker?.addEventListener('message',e=>{
  if(e.data?.type!=='SKL_MATCH'||!/^#\/liga[123]\/tekma\/\d+$/.test(e.data.hash))return;
  if(document.getElementById('ct-pop')?.open)Court.close();
  for(const {id,close} of _MODALS){
    const node=document.getElementById(id);
    if(node&&getComputedStyle(node).display!=='none'&&typeof window[close]==='function')window[close]();
  }
  if(location.hash!==e.data.hash)location.hash=e.data.hash;
});
