// Na zahtevo naložene analize članskih lig.
const Analize=(()=>{
  const {esc,fmt,teams,result}=Court, el=id=>document.getElementById(id);
  const mean=a=>a.reduce((s,n)=>s+n,0)/Math.max(1,a.length);
  const signed=n=>(n>0?'+':'')+fmt(n);
  const dateSort=(a,b)=>a.dateTime.localeCompare(b.dateTime);
  const rd=m=>m.competitions?.[0]?.competitionPhaseName==='Redni del';
  const reg=()=>allMatches.filter(rd).sort(dateSort);
  const done=m=>m.status==='FINISHED', finished=()=>reg().filter(done);
  const names=a=>[...new Set(a.flatMap(teams))].sort((a,b)=>a.localeCompare(b,'sl'));
  const sides=m=>[m.firstTeamScore,m.secondTeamScore];
  const winner=m=>teams(m)[+(m.secondTeamScore>m.firstTeamScore)];
  const young=p=>p[F.born]>0&&age(p[F.born])<21;
  const empty='<p class="ct-meta">Še ni dovolj podatkov.</p>';
  const card=(title,body,sub='')=>`<section class="ct-panel"><h2>${esc(title)}</h2>${sub?`<p class="ct-meta">${esc(sub)}</p>`:''}${body||empty}</section>`;
  const label=(title,value,sub='')=>`<span class="pl-name">${esc(title)}${sub?`<small>${esc(sub)}</small>`:''}</span><b>${esc(value)}</b>`;
  const row=(...a)=>`<div class="pl-row">${label(...a)}</div>`;
  const match=(m,...a)=>`<button class="pl-row" onclick="SKL.match(${m.id})">${label(...a)}</button>`;
  const club=(t,...a)=>`<button class="pl-row" data-t="${esc(t)}" onclick="showTeamProfile(this.dataset.t)">${label(t,...a)}</button>`;
  const options=(a,v)=>a.map(n=>`<option value="${esc(n)}" ${v===n?'selected':''}>${esc(n)}</option>`).join('');
  function spark(log){
    if(log.length<2)return '';
    const a=log.slice(-8).map(g=>g.pts),max=Math.max(...a,1);
    const pts=a.map((n,i)=>[2+76*i/(a.length-1),27-24*n/max]);
    return `<svg class="pl-spark" viewBox="0 0 80 30" role="img" aria-label="Točke po tekmah · ${a.join(', ')}"><polyline points="${pts.join(' ')}" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linejoin="round"/><circle cx="78" cy="${pts.at(-1)[1]}" r="2" fill="currentColor"/></svg>`;
  }
  function player(x,v,sub){
    const {p,log}=x;
    return `<button class="pl-row" onclick="openPlayerByPid(${+p[F.pid]})">${SKL.photo(p,true)}<span class="pl-name">${esc(p[F.name])}<small>${esc(sub??p[F.team])}</small></span>${log?spark(log):''}<b>${esc(v)}</b></button>`;
  }
  function logs(){
    const map=new Map(finished().map(m=>[m.id,m]));
    return getLeaguePlayers().map(p=>({p,log:Court.games(p[F.pid],map)})).filter(x=>x.log.length);
  }
  let span=5;
  function form(n=span){
    span=n;
    const rows=logs().map(x=>{
      const v=x.log.map(g=>g.pts),recent=mean(v.slice(-n)),avg=mean(v);
      let best=0,streak=0;
      for(const s of v){streak=s>=20?streak+1:0;best=Math.max(best,streak)}
      return {...x,recent,avg,delta:recent-avg,best,streak};
    });
    const valid=rows.filter(x=>x.log.length>=n);
    const rank=(a,key,fn,desc=1)=>a.slice().sort((x,y)=>desc*(y[key]-x[key])||y.recent-x.recent).slice(0,8).map(x=>player(x,...fn(x))).join('');
    const change=x=>[signed(x.delta),fmt(x.avg)+' → '+fmt(x.recent)+' tč'];
    el('pl-forma').innerHTML=`<div class="pl-controls">${[3,5].map(k=>`<button aria-pressed="${n===k}" onclick="Analize.form(${k})">Zadnj${k===3?'i 3 nastopi':'ih 5 nastopov'}</button>`).join('')}</div>
    <p class="ct-meta">Redni del · točke na nastop. Graf kaže do osem zadnjih nastopov. Sprememba je razlika glede na povprečje celotne sezone.</p>
    <div class="pl-grid">
    ${card('Najbolj vroči',rank(valid,'recent',x=>[fmt(x.recent)]))}
    ${card('Mladi na vrhu',rank(valid.filter(x=>young(x.p)),'recent',x=>[fmt(x.recent),x.p[F.team]+' · '+x.p[F.born]]),'Mlajši od 21 let v letu začetka sezone')}
    ${card('Največji skok',rank(valid.filter(x=>x.delta>.05),'delta',change))}
    ${card('Pod svojim povprečjem',rank(valid.filter(x=>x.delta<-.05),'delta',change,-1))}
    ${card('Najdaljši nizi z 20+ točkami',rank(rows.filter(x=>x.best),'best',x=>[x.best+'×','Trenutni niz · '+x.streak]),'Zaporedni nastopi v rednem delu')}</div>`;
  }

  // Moč ob začetku tekme, brez rezultatov kasnejših tekem.
  function surprises(){
    const r={},out=[];
    for(const m of finished()){
      const [a,b]=teams(m),x=r[a]??1500,y=r[b]??1500,s=+(winner(m)===a);
      const p=eloWinProb(x+HOME_ELO,y),chance=s?p:1-p;
      if(chance<.5)out.push({m,chance});
      const delta=32*(s-eloWinProb(x,y));
      r[a]=Math.round(x+delta);r[b]=Math.round(y-delta);
    }
    return out.sort((a,b)=>a.chance-b.chance);
  }
  function insights(){
    const games=finished(),players=logs(),years={},bench={};
    const come=games.filter(m=>!Portal.fix(m.id)).map(m=>({m,x:Court.turning(m)})).filter(r=>r.x?.down>0).sort((a,b)=>b.x.down-a.x.down);
    const close=games.filter(m=>Math.abs(m.firstTeamScore-m.secondTeamScore)<=5);
    const table=computeTeamStats(games,'Redni del');
    const venue=(k)=>table.slice().sort((a,b)=>b[k+'W']-a[k+'W']||a[k+'L']-b[k+'L']).slice(0,6).map(t=>club(t.name,t[k+'W']+' – '+t[k+'L'])).join('');
    for(const x of players){
      const a=x.log.map(g=>g.pts),avg=mean(a);
      x.sigma=Math.sqrt(mean(a.map(n=>(n-avg)**2)));x.avg=avg;
      x.pts=a.reduce((s,n)=>s+n,0);x.need=100-x.pts%100;
      if(x.p[F.born]){const yr=years[x.p[F.born]]??={pts:0,n:0};yr.pts+=x.pts;yr.n++}
    }
    for(const m of games)for(const [i,t] of teams(m).entries()){
      const ps=matchStatsCache[m.id]?.[i?'secondTeam':'firstTeam']?.playerStats||[];
      if(ps.filter(p=>p.startingLineup===true).length===5&&ps.every(p=>typeof p.startingLineup==='boolean')){
        (bench[t]??=[]).push(ps.filter(p=>!p.startingLineup).reduce((s,p)=>s+(p.points||0),0));
      }
    }
    el('pl-utrinki').innerHTML=`<p class="ct-meta">Redni del · izberi vrstico za podrobnosti.</p><div class="pl-grid">
    ${card('Največji preobrati',come.slice(0,6).map(({m,x})=>match(m,x.team,'−'+x.down,Court.other(m,x.team)+' · '+result(m))).join(''),'Zaostanek zmagovalca po minutah. Le popolni izvirni poteki.')}
    ${card('Presenečenja',surprises().slice(0,6).map(({m,chance})=>match(m,winner(m),fmt(100*chance)+' %',Court.other(m,winner(m))+' · '+result(m))).join(''),'Ocenjena možnost zmagovalca pred tekmo po sistemu Elo z domačo prednostjo.')}
    ${card('Kralji tesnih končnic',computeTeamStats(close,'Redni del').sort((a,b)=>b.W-a.W||a.L-b.L).slice(0,6).map(t=>club(t.name,t.W+' – '+t.L)).join(''),'Zmage in porazi z največ petimi točkami razlike')}
    ${card('Najtesnejše tekme',close.sort((a,b)=>Math.abs(a.firstTeamScore-a.secondTeamScore)-Math.abs(b.firstTeamScore-b.secondTeamScore)).slice(0,6).map(m=>match(m,teams(m).join(' – '),result(m))).join(''))}
    ${card('Doma · Z – P',venue('home'))}${card('V gosteh · Z – P',venue('away'))}
    ${Object.keys(bench).length?card('Točke s klopi',Object.entries(bench).sort((a,b)=>mean(b[1])-mean(a[1])).slice(0,6).map(([t,a])=>club(t,fmt(mean(a)),nTekem(a.length))).join(''),'Povprečje tekem z znano začetno peterko'):''}
    ${card('Najbolj stalni strelci',players.filter(x=>x.log.length>=5&&x.avg>=10).sort((a,b)=>a.sigma-b.sigma).slice(0,6).map(x=>player(x,fmt(x.sigma),fmt(x.avg)+' tč na nastop')).join(''),'Najnižji standardni odklon točk · vsaj 5 nastopov in povprečje 10 točk')}
    ${card('Lov na stotico',players.filter(x=>x.need<=25).sort((a,b)=>a.need-b.need||b.pts-a.pts).slice(0,6).map(x=>player(x,'še '+x.need,x.pts+' → '+(x.pts+x.need))).join(''),'Do naslednje stotice točk v sezoni')}
    ${card('Najuspešnejši letniki',Object.entries(years).sort((a,b)=>b[1].pts-a[1].pts).slice(0,6).map(([y,v])=>row('Letnik '+y,v.pts+' tč',nIgralcev(v.n))).join(''))}</div>`;
  }
  let reportId=0;
  async function scout(want){
    const id=++reportId,all=finished(),clubs=names(all),t=clubs.includes(want)?want:clubs[0],root=el('pl-skavt');
    if(!t){root.innerHTML=empty;return}
    _routeWrite([currentLeague,'skavt',t]);
    const ms=all.filter(m=>teams(m).includes(t)),table=computeTeamStats(all,'Redni del'),r=table.find(x=>x.name===t);
    const side=m=>+(m.secondTeamName===t);
    const scores=ms.map(m=>sides(m)[side(m)]);
    const qs=ms.map(m=>{
      const sc=Portal.fix(m.id)?.rows||matchStatsCache[m.id]?.scoreChanges;
      if(!sc||!Court.turning(m))return;
      const quarters=_cetrtineIzScoreChanges(sc,...sides(m));
      if(quarters?.some(q=>q.a<0||q.b<0))return;
      return quarters?.map(q=>side(m)?[q.b,q.a]:[q.a,q.b]);
    }).filter(Boolean);
    const players=P.filter(p=>normalizeTeamName(p[F.team])===normalizeTeamName(t)&&p[F.T]>0);
    const per=(p,k)=>p[k]/p[F.T];
    const top=(k,qual=()=>true,val=p=>fmt(per(p,k)))=>players.filter(qual).sort((a,b)=>per(b,k)-per(a,k)).slice(0,4).map(p=>player({p},val(p))).join('');
    const margin=(r.ptsFor-r.ptsAga)/r.T,avg=all.reduce((s,m)=>s+m.firstTeamScore+m.secondTeamScore,0)/(2*all.length);
    const metrics=[['Napad',r.ptsFor/r.T-avg],['Obramba',avg-r.ptsAga/r.T],['Doma',mean(ms.filter(m=>!side(m)).map(m=>m.firstTeamScore-m.secondTeamScore))],['V gosteh',mean(ms.filter(side).map(m=>m.secondTeamScore-m.firstTeamScore))]];
    const metricRows=pos=>metrics.filter(([,v])=>pos?v>=0:v<0).map(([k,v])=>row(k,signed(v)+' tč')).join('')||'<p class="ct-meta">Brez odstopanj v to smer.</p>';
    root.innerHTML=`<div class="pl-controls"><select aria-label="Klub za analizo" onchange="Analize.scout(this.value)">${options(clubs,t)}</select><button id="pl-print" disabled onclick="window.print()">Natisni / shrani PDF</button></div>
    <article id="pl-report"><header style="--club:${barvaEkipe(t)}">${teamLogoHtml(t,56)}<div><small>${esc(getLg().short)} · ${_currentSeason+1999}/${_currentSeason+2000} · redni del</small><h2>${esc(t)}</h2><strong>${r.W} Z · ${r.L} P · ${signed(margin)} tč na tekmo</strong></div>${spark(scores.map(pts=>({pts})))}</header>
    <div class="pl-grid">
    ${card('Rezultati',row('Doma',r.homeW+' – '+r.homeL)+row('V gosteh',r.awayW+' – '+r.awayL)+row('Dosežene / prejete',fmt(r.ptsFor/r.T)+' / '+fmt(r.ptsAga/r.T)))}
    ${card('Po četrtinah',qs.length?[0,1,2,3].map(i=>row((i+1)+'. četrtina',fmt(mean(qs.map(q=>q[i][0])))+' / '+fmt(mean(qs.map(q=>q[i][1]))))).join(''):'',qs.length?'Dosežene / prejete · '+nTekem(qs.length):'')}
    ${card('Prednosti',metricRows(true))}${card('Kje izgublja',metricRows(false))}
    </div><p class="ct-meta">Napad in obramba sta primerjana z ligaškim povprečjem (${fmt(avg)} tč). Pozitivna obramba pomeni manj prejetih točk. Doma in v gosteh je prikazana povprečna razlika.</p>
    <div class="pl-grid">${card('Vodilni strelci',top(F.toc),'Točke na nastop v sezoni')}
    ${card('Nevarni za tri',top(F.fg3m,p=>p[F.fg3m]>0,p=>fmt(per(p,F.fg3m))+(leagueHasFullStats()&&p[F.fg3a]?' · '+fmt(100*p[F.fg3m]/p[F.fg3a])+' %':'')),'Zadete trojke na nastop v sezoni')}</div>
    <div id="pl-extra" class="pl-grid"></div><p class="ct-meta">Slovenska košarka · Blaž Erčulj · Vir KZS${leagueHasFullStats()?' in FIBA':' · Podatki o postavah in lokacijah metov niso na voljo.'}</p></article>`;
    if(leagueHasFullStats()){
      const [shots,units]=await Promise.all([naloziMete(),naloziPeterke()]);
      if(reportId!==id||!el('pl-extra'))return;
      const normalized=normalizeTeamName(t);
      const v=shots?.vsi.filter(x=>x.ekipa===normalized&&ms.some(m=>m.id===x.mid))||[];
      const lineups=units?.ekipe[normalized]?.peterke?.filter(x=>x.min>=5).sort((a,b)=>(b.za-b.proti)-(a.za-a.proti)).slice(0,3)||[];
      el('pl-extra').innerHTML=card('Mesta metov',v.length?KM_CONE.map(([k,a])=>{
        const shots=v.filter(x=>x.cona===k),n=shots.length,hits=shots.filter(x=>x.z).length;
        return row(a,n?hits+'/'+n+' · '+fmt(100*hits/n)+' %':'—');
      }).join(''):'','Zadetki / poskusi · redni del')+card('Najboljše peterke',lineups.map(l=>row(l.p.map(pid=>Court.player(pid)?.[F.name]||'Igralec '+pid).join(' · '),signed(l.za-l.proti),fmt(l.min)+' min')).join(''),'Razlika v točkah v sezoni · vsaj 5 minut');
    }
    el('pl-print').disabled=false;
  }


  const eastern=m=>/vzhod/i.test(m.competitions?.[0]?.competitionPhaseGroupName||'');
  const grouped=(a,region)=>currentLeague==='liga3'?a.filter(m=>eastern(m)===(region==='Vzhod')):a;
  const ranked=(a,official=false)=>applyFibaTiebreakers(computeTeamStats(a,'Redni del'),a,'Redni del',official);
  let sim,job;
  function simulator(region='Vzhod',want=''){
    clearTimeout(job);
    const list=grouped(reg(),region),clubs=names(list),root=el('pl-simulator');
    if(!clubs.length){root.innerHTML=empty;return}
    const team=clubs.includes(want)?want:clubs[0],future=list.filter(m=>!done(m));
    const last=currentLeague==='liga1',cut=last?7:8;
    sim={region,team,list,clubs,future,cut,last,prob:future.map(m=>predictWinProb(...teams(m)).p1/100)};
    const input=(m,i)=>`<input type="number" inputmode="numeric" min="0" max="299" step="1" id="pl-s${m.id}-${i}" aria-label="${esc(teams(m)[i])} · ${m.round}. kolo" oninput="Analize.predict()" placeholder="–">`;
    root.innerHTML=`<div class="pl-controls">${currentLeague==='liga3'?`<select aria-label="Skupina" onchange="Analize.simulator(this.value)">${options(['Vzhod','Zahod'],region)}</select>`:''}
      <select aria-label="Izberi ekipo" onchange="Analize.select(this.value)">${options(clubs,team)}</select>
      ${future.length?'<button onclick="Analize.scenario(true)">Zmaga na naslednjih 3</button><button onclick="Analize.scenario(false)">Ponastavi</button>':''}</div>
      <p class="ct-meta">Redni del · prvih ${cut} v končnico. ${last?'Zadnje mesto pomeni izpad.':currentLeague==='liga2'?'Zadnje štiri ekipe igrajo za obstanek.':'Zadnji dve mesti v skupini sta zunaj končnice.'} Rezultati veljajo le v tem prikazu.</p>
      <div class="pl-grid pl-sim"><section class="ct-panel"><h2>Vnesi rezultate</h2><p id="pl-error" class="ct-meta" role="status"></p><div class="pl-fixtures">
      ${future.map((m,i)=>`${!i||m.round!==future[i-1].round?`<h3>${m.round}. kolo</h3>`:''}<div class="pl-fixture"><span>${esc(m.firstTeamName)}</span>${input(m,0)}${input(m,1)}<span>${esc(m.secondTeamName)}</span></div>`).join('')||'Redni del je zaključen.'}</div></section>
      <div id="pl-projection"></div></div>
      <details class="ct-panel"><summary>Kako deluje izračun?</summary><p>Vpisani izidi so fiksni. Za druge tekme 1.000-krat izžrebamo zmagovalca po trenutnem modelu Elo z domačo prednostjo in močjo postav, kjer je na voljo. Moči se med simulacijo ne spreminjajo. Izžrebane razlike znašajo od 1 do 20 točk. Izenačenja ob koncu ocenimo po medsebojnih izidih in koš razliki. Vmesna lestvica uporablja točke in koš razliko. Cilj zmag je mediana zmag zadnje ekipe nad črto. Izračun je ocena brez kazni, posebnih registracij in tekem po rednem delu.</p></details>`;
    predict(true);
  }
  function select(team){sim.team=team;predict(true)}
  function inputs(m){return [0,1].map(i=>el('pl-s'+m.id+'-'+i))}
  function scenario(win){
    let n=0;
    for(const m of sim.future){
      if(win&&(!teams(m).includes(sim.team)||n++>=3))continue;
      inputs(m).forEach((input,i)=>input.value=win?(teams(m)[i]===sim.team?85:75):'');
    }
    predict(true);
  }
  function predict(now=false){
    clearTimeout(job);
    const {list,future,cut,team}=sim;
    let invalid=0,count=0;
    const projected=list.map(m=>{
      if(done(m))return m;
      const boxes=inputs(m),[a,b]=boxes.map(x=>x.valueAsNumber);
      const valid=boxes.every(x=>x.value!==''&&x.validity.valid)&&a!==b;
      const error=!valid&&boxes.some(x=>x.value!==''||x.validity.badInput);
      boxes.forEach(x=>x.setAttribute('aria-invalid',error));if(error)invalid++;
      if(!valid)return m;
      count++;
      return {...m,status:'FINISHED',firstTeamScore:a,secondTeamScore:b};
    });
    el('pl-error').textContent=invalid?'Vpiši dva različna cela rezultata od 0 do 299. Označeni pari so izpuščeni.':'Vneseni pari · '+count+' / '+future.length;
    const table=ranked(projected,!count);
    for(const name of sim.clubs)if(!table.some(x=>x.name===name))table.push({name,W:0,L:0});
    el('pl-projection').innerHTML=card('Poskusna lestvica',`<div class="pl-tbl"><div><span>Ekipa</span><b>Z</b><b>P</b><b>TČ</b><b title="Možnost končnice">K %</b></div>${table.map((x,i)=>`<div class="${i===cut?'pl-cut':''} ${x.name===team?'pl-focus':''}"><span>${i+1}. ${esc(x.name)}</span><b>${x.W}</b><b>${x.L}</b><b>${2*x.W+x.L}</b><b id="pl-p${i}">…</b></div>`).join('')}</div>`,'K % · ocenjena možnost končnice')+'<div id="pl-odds" aria-live="polite"></div>';
    const work=()=>{if(el('pl-odds')&&el('tab-simulator').classList.contains('active'))odds(projected,table)};
    if(now)work();else job=setTimeout(work,120);
  }
  function odds(projected,table){
    const {team,cut,last,clubs,future,prob}=sim;
    const pending=projected.filter(m=>!done(m)),rounds=pending.length?1000:1;
    const base=projected.filter(done),dist=Array(clubs.length).fill(0),play=new Map(clubs.map(t=>[t,0])),targets=[];
    let seed=127;
    const random=()=>((seed=Math.imul(seed,1664525)+1013904223>>>0)/4294967296);
    const sample=pending.map(m=>({...m,status:'FINISHED',p:prob[future.indexOf(m)]}));
    for(let i=0;i<rounds;i++){
      for(const m of sample){
        const home=random()<m.p,d=1+Math.floor(random()*20);
        m.firstTeamScore=75+(home?d:0);m.secondTeamScore=75+(home?0:d);
      }
      const order=sample.length?ranked([...base,...sample]):table;
      order.slice(0,cut).forEach(x=>play.set(x.name,play.get(x.name)+1));
      dist[order.findIndex(x=>x.name===team)]++;
      targets.push(order[cut-1]?.W||0);
    }
    const pct=v=>fmt(v*100/rounds)+' %';
    table.forEach((x,i)=>el('pl-p'+i).textContent=fmt(play.get(x.name)*100/rounds));
    const need=Math.max(0,targets.sort((a,b)=>a-b)[Math.floor(rounds/2)]-table.find(x=>x.name===team).W);
    const left=pending.filter(m=>teams(m).includes(team)).length;
    el('pl-odds').innerHTML=card(team,row('Končnica',pct(play.get(team)))+
      row(last?'Izpad':currentLeague==='liga2'?'Skupina za obstanek':'Zunaj končnice',pct(last?dist.at(-1):rounds-play.get(team)))+
      (left?row('Še zmag do ocenjene meje',need>left?'Več kot '+left:need,'Preostale tekme · '+left):'')+
      '<h3>Končno mesto v rednem delu</h3>'+dist.map((n,i)=>n?`<div class="pl-dist"><b>${i+1}.</b><div><i style="width:${100*n/rounds}%"></i></div><b>${pct(n)}</b></div>`:'').join(''));
  }
  function social(){
    const a=finished(),rounds=[...new Set(a.map(m=>m.round))].sort((a,b)=>b-a);
    el('pl-social').innerHTML=card('Instagram · paket kroga',rounds.length?`<div class="pl-controls"><select aria-label="Kolo za paket" id="pl-round">${rounds.map(i=>`<option value="${i}">${i}. kolo</option>`).join('')}</select><button id="pl-export" onclick="Analize.pack(this)">Prenesi 7 slik · ZIP</button></div><p role="status" id="pl-progress"></p>`:'','Rezultati, lestvica, MVP, peterka, presenečenje, mladi igralec in rekordi · 1080 × 1920');
  }
  async function pack(btn){
    const progress=el('pl-progress');btn.disabled=true;
    try{
      const k=+el('pl-round').value,all=reg().filter(m=>m.round===k),list=all.filter(done);
      const best=Court.performances(list),top=best[0],junior=best.find(x=>young(x.p));
      const seen=new Set(),five=best.filter(x=>!seen.has(x.p[F.pid])&&seen.add(x.p[F.pid])).slice(0,5);
      const upset=surprises().find(x=>list.includes(x.m));
      const score=(m)=>[teams(m).join(' – '),done(m)?result(m):'Še brez izida'];
      const stats=[['Točke','pts'],...(leagueHasFullStats()?[['Skoki','reb'],['Podaje','ast'],['Učinkovitost','efe']]:[])];
      const records=stats.map(([name,key])=>{
        const x=best.filter(x=>Number.isFinite(x.g[key])).sort((a,b)=>b.g[key]-a.g[key])[0];
        return x?[x.p[F.name],name+' · '+x.g[key]]:null;
      }).filter(Boolean);
      const high=list.slice().sort((a,b)=>b.firstTeamScore+b.secondTeamScore-a.firstTeamScore-a.secondTeamScore)[0];
      records.push([teams(high).join(' – '),'Skupaj · '+(high.firstTeamScore+high.secondTeamScore)]);
      const standing=(currentLeague==='liga3'?['Vzhod','Zahod']:['']).flatMap(group=>{
        const g=grouped(reg(),group);
        return ranked(g.map(m=>m.round>k?{...m,status:'SCHEDULED'}:m)).map((r,i)=>[(group?group[0]+'  ':'')+(i+1)+'. '+r.name,r.W+' Z   '+r.L+' P']);
      });
      const lines=x=>x?[x.p[F.name],x.g.pts+' tč'+(leagueHasFullStats()?'   '+x.g.reb+' sk   '+x.g.ast+' pod':'')]:null;
      const slides=[
        ['Rezultati',all.map(score)],['Lestvica po kolu',standing],['MVP kroga',[lines(top)],top?.p],
        ['Peterka kroga',five.map(lines)],['Presenečenje',upset?[score(upset.m),[winner(upset.m),'Elo · '+fmt(100*upset.chance)+' %']]:[['Brez presenečenja po modelu Elo','']]],
        ['Mladi igralec U21',[lines(junior)],junior?.p],['Rekordi kroga',records]
      ];
      await Studio.bundle(slides,k,list.length,all.length,progress);
    }catch(e){progress.textContent='Prenos ni uspel. Poskusi znova.';console.warn(e)}
    finally{btn.disabled=false}
  }
  function render(t,want){
    return ({forma:()=>form(),simulator:()=>simulator(),skavt:()=>scout(want),utrinki:insights,social})[t]?.();
  }
  return {render,form,scout,simulator,select,predict,scenario,pack};
})();
