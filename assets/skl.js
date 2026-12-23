// Skupni prikazi. Uporabljajo izbrano ligo, sezono in obstoječe zapisnike strani.
const SKL = (() => {
  const el=id=>document.getElementById(id);
  const esc=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const icon=id=>`<svg class="ic" aria-hidden="true"><use href="#i-${id}"/></svg>`;
  const num=n=>Number.isFinite(n)?n.toFixed(1).replace('.',','):'–';
  const dateSort=(a,b)=>new Date(a.dateTime)-new Date(b.dateTime);
  const phase=m=>m.competitions?.[0]?.competitionPhaseName||'Redni del';
  const key=m=>phase(m)+'|'+(m.round||0);
  const live=m=>m.status==='LIVE'||liveScores[m.id]?.isLive;
  const complete=m=>m.status==='FINISHED';
  const label=m=>phase(m)==='Redni del'?`${m.round}. krog`:phase(m)+(m.round?' · '+m.round+'. krog':'');
  const short={'Perspektiva Ilirija':'Ilirija','Hopsi Polzela':'Hopsi','GGD Šenčur':'Šenčur','Thermana Laško':'Laško','ECE Triglav Kranj':'Triglav','Kansai Helios Domžale':'Helios'};
  const club=t=>`<span class="sk-long">${esc(t)}</span><span class="sk-short">${esc(short[t]||t)}</span>`;
  const form=t=>`<span class="sk-form">${t.form.slice(-5).map(w=>`<span class="form-dot ${w?'w':'l'}">${w?'Z':'P'}</span>`).join('')}</span>`;
  const day=m=>new Date(m.dateTime).toLocaleDateString('sl-SI',{weekday:'long',day:'numeric',month:'long'});
  let chosen=null,group=0,leadersIndex=0,homeSet=[];
  function reset(){
    chosen=null;group=0;leadersIndex=0;
    setLigaPhase('all',false);
    el('phase-filter').value='all';
    matchPage=-1;matchTab='rd';playoffPhaseFilter=null;
    el('mt-rd-wrap').style.display='block';el('mt-playoff-wrap').style.display='none';
    el('mt-rd').classList.add('active');el('mt-pf').classList.remove('active');
    el('sk-league').value=currentLeague;
    try{localStorage.setItem('skl-league',currentLeague)}catch{}
  }
  function entry(){
    let lg;
    try{lg=localStorage.getItem('skl-league')}catch{}
    selectLeague(Object.hasOwn(LEAGUES,lg)?lg:'liga1');
  }
  function nav(t){
    const primary=['pregled','tekme','lestvica','liga'];
    for(const b of document.querySelectorAll('.mbn-btn')){
      const on=b.id==='mbn-'+(primary.includes(t)?t:'more');
      b.classList.toggle('active',on);
      if(on)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');
    }
    const more=el('analytics-btn');
    more.classList.toggle('sk-selected',!primary.includes(t)&&t!=='live');
    el('sk-league').value=currentLeague;
    document.body.dataset.view=t;
    Portal.show(t);
    badge();
  }
  function badge(){
    const n=allMatches.filter(live).length;
    el('live-badge').style.display=n?'inline-flex':'none';
    el('live-count-badge').style.display=n?'inline-flex':'none';
    el('live-count-badge').textContent=n;
    el('live-nav-btn').classList.toggle('playing',n>0);
  }
  // Tekme so razvrščene po fazi in krogu. Skupini 3. SKL si delita krog.
  function rounds(list){
    const buckets=new Map();
    for(const m of [...list].sort(dateSort)){
      const k=key(m);
      if(!buckets.has(k))buckets.set(k,[]);
      buckets.get(k).push(m);
    }
    return [...buckets.values()].sort((a,b)=>phase(a[0])===phase(b[0])?a[0].round-b[0].round:dateSort(a[0],b[0]));
  }
  function current(list){
    const ordered=[...list].sort(dateSort);
    const m=ordered.find(live)||ordered.filter(complete).at(-1)||ordered[0];
    return m?key(m):null;
  }
  function controls(groups,idx,home){
    const move=delta=>`<button class="sk-arrow" aria-label="${delta<0?'Prejšnji':'Naslednji'} krog" ${!groups[idx+delta]?'disabled':''} onclick="SKL.change(${idx+delta},${home})"><svg width="17" height="17" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="2"><path d="${delta<0?'M13 4l-6 6 6 6':'M7 4l6 6-6 6'}"/></svg></button>`;
    return `<div class="sk-picker">${move(-1)}<label><strong>${esc(label(groups[idx][0]))}</strong><select aria-label="Izberi krog" onchange="SKL.change(+this.value,${home})">${groups.map((g,i)=>`<option value="${i}" ${i===idx?'selected':''}>${esc(label(g[0]))}</option>`).join('')}</select></label>${move(1)}</div>`;
  }
  function available(){return allMatches.filter(m=>m.firstTeamName&&m.secondTeamName)}
  function change(idx,home){
    if(home){
      chosen=key(rounds(available())[idx][0]);
      el('sk-round').innerHTML=roundPanel();
      Court.round(homeSet);
    }else{matchPage=idx;renderMatches()}
  }
  function groupRows(matches,detail){
    let last='';
    const done=matches.every(complete);
    return [...matches].sort((a,b)=>Number(!!live(b))-Number(!!live(a))||(done?dateSort(b,a):dateSort(a,b))).map(m=>{
      const ls=liveScores[m.id]||{},now=live(m),over=complete(m),date=day(m);
      const a=now?(ls.score1??m.firstTeamScore??0):m.firstTeamScore;
      const b=now?(ls.score2??m.secondTeamScore??0):m.secondTeamScore;
      const team=(name,lost)=>`<span class="sk-club ${lost?'sk-lost':''}">${club(name)}${teamLogoHtml(name,38)}</span>`;
      const status=now?'V živo':over?'Končano':'Spored';
      const k=date+status;
      const hd=last===k?'':`<div class="sk-day"><span>${esc(date)}</span><span class="${now?'sk-now':''}">${status}</span></div>`;
      last=k;
      const sub=[!over&&!now&&brezUre(m.dateTime)&&"Ura še ni objavljena",m.competitions?.[0]?.competitionPhaseGroupName,detail&&m.sportHallName,detail&&over&&m.attendance>0&&m.attendance+' gledalcev',now&&ls.quarter&&ls.quarter+'. četrtina',now&&ls.time].filter(Boolean).join(' · ');
      const points=over||now?`<b class="${over&&a<b?'sk-lost':''}">${esc(a??'–')}</b><i>:</i><b class="${over&&b<a?'sk-lost':''}">${esc(b??'–')}</b>`:esc(uraTekme(m.dateTime)||'–');
      return hd+`<button class="sk-game" data-score-id="${+m.id}" onclick="SKL.match(${Number(m.id)})"><span class="sk-line">${team(m.firstTeamName,over&&a<b)}<span class="sk-score ${now?'sk-now':''}">${points}</span>${team(m.secondTeamName,over&&b<a)}</span>${sub?`<span class="sk-venue">${esc(sub)}</span>`:''}</button>`;
    }).join('');
  }
  function roundPanel(){
    const list=available(),groups=rounds(list);
    if(!groups.length)homeSet=[];
    if(!groups.length)return '<div class="empty">Razpored še ni na voljo.</div>';
    const active=chosen||current(list);
    const idx=Math.max(0,groups.findIndex(g=>key(g[0])===active));
    const set=groups[idx];homeSet=set;
    return `<div class="sk-head"><h2>${set.some(m=>live(m)||complete(m))?'Rezultati':'Spored'}</h2>${controls(groups,idx,true)}</div>${groupRows(set,false)}<div class="sk-end"><button class="sk-link pl-all" onclick="showTab('dan')">Tekmovalni dan ↗</button><button class="sk-link" onclick="SKL.schedule()">Vse tekme →</button></div>`;
  }
  function schedule(){
    const list=available(),m=list.find(m=>key(m)===(chosen||current(list)));
    el('team-filter-m').value='';
    const playoff=m&&['Četrtfinale','Polfinale','Finale','Osmina finala','Liga za obstanek'].includes(phase(m));
    if(playoff)playoffPhaseFilter=phase(m);
    matchPage=-1;
    setMatchTab(playoff?'playoff':'rd');
    if(!playoff&&m){
      const idx=rounds(regularMatches()).findIndex(g=>key(g[0])===key(m));
      if(idx>=0)matchPage=idx;
    }
    showTab('tekme');
  }
  function fixtures(list){
    const groups=rounds(list);
    // Dokler obiskovalec sam ne izbere kroga, sledi tekoči tekmi.
    const active=current(list);
    const idx=groups[matchPage]?matchPage:Math.max(0,groups.findIndex(g=>key(g[0])===active));
    el('mt-page-btns').innerHTML=groups.length?`<div class="sk-head"><h2>Redni del</h2>${controls(groups,idx,false)}</div>`:'';
    el('matches-wrap').innerHTML=groups.length?groupRows(groups[idx],true):'<div class="empty">Ni tekem za izbrano ekipo.</div>';
  }
  async function match(id){
    if(!window._fullDataLoaded&&_nalaganje)await _nalaganje.p;
    if(allMatches.some(m=>m.id===id))openMatch(id);
  }
  function upcoming(m){
    if(!m)return '';
    return `<button class="sk-card sk-next" onclick="SKL.match(${Number(m.id)})"><span><span class="sk-tag">Naslednja tekma</span><span class="sk-pair"><span>${teamLogoHtml(m.firstTeamName,29)}${club(m.firstTeamName)}</span><i>–</i><span>${teamLogoHtml(m.secondTeamName,29)}${club(m.secondTeamName)}</span></span></span><span class="sk-date"><b>${esc(uraTekme(m.dateTime)||'Brez ure')}</b>${esc(new Date(m.dateTime).toLocaleDateString('sl-SI',{weekday:'short',day:'numeric',month:'short'}))}</span><span aria-hidden="true">›</span></button>`;
  }
  function ranking(){
    const third=currentLeague==='liga3';
    const list=allMatches.filter(m=>complete(m)&&phase(m)==='Redni del'&&(!third||Number(!/vzhod/i.test(m.competitions?.[0]?.competitionPhaseGroupName||''))===group));
    let rows=computeTeamStats(list,'Redni del').sort((a,b)=>(2*b.W+b.L)-(2*a.W+a.L)||b.W-a.W);
    if(rows.length)rows=applyFibaTiebreakers(rows,allMatches,'Redni del');
    const choices=third?`<div class="sk-tabs">${['Vzhod','Zahod'].map((x,i)=>`<button aria-pressed="${group===i}" onclick="SKL.region(${i})">${x}</button>`).join('')}</div>`:'';
    return `<div class="sk-head"><h2>Lestvica</h2><button class="sk-link" onclick="showTab('lestvica')">Vse ekipe →</button></div>${choices}
    <div class="sk-rank sk-labels"><span>#</span><span>Ekipa</span><span>Z</span><span>P</span><span>TČ</span><span>Forma</span></div>
    ${rows.slice(0,5).map((t,i)=>`<button class="sk-rank" data-team="${esc(t.name)}" onclick="showTeamProfile(this.dataset.team)"><span>${i+1}</span><span>${teamLogoHtml(t.name,29)}${club(t.name)}</span><span>${t.W}</span><span>${t.L}</span><b>${2*t.W+t.L}</b>${form(t)}</button>`).join('')||'<div class="empty">Ni odigranih tekem.</div>'}`;
  }
  function region(i){group=i;el('sk-ranks').innerHTML=ranking()}
  function photo(p,mini=false){
    const pid=p[F.pid],pic=playerCutoutUrl(pid),orig=playerPhotoUrl(pid);
    const init=esc(p[F.name].split(' ').map(w=>w[0]).join('').slice(0,2));
    return `<span class="${mini?'sk-avatar':'sk-portrait'}" style="--team:${barvaEkipe(p[F.team])}">${pic||orig?`<img ${mini?'loading="lazy"':''} src="${esc(pic||orig)}" alt="" data-original="${esc(orig||'')}" data-initials="${init}" onerror="SKL.fallback(this)">`:init}</span>`;
  }
  function fallback(img){
    if(img.dataset.original&&img.getAttribute('src')!==img.dataset.original){
      img.classList.add('sk-plain');img.src=img.dataset.original;
    }else img.parentElement.textContent=img.dataset.initials;
  }
  function player(p,profile=false){
    const t=Math.max(1,p[F.T]),name=p[F.name].trim().split(/\s+/),last=name.pop(),full=leagueHasFullStats();
    const st=full?[['Točke',p[F.toc]],['Skoki',p[F.nap]+p[F.obr]],['Podaje',p[F.pod]],['EFE',p[F.efe]]]:[['Točke',p[F.toc]],['Trojke',p[F.fg3m]],['Zadeti PM',p[F.ftm]],['Osebne',p[F.pz]]];
    const tag=profile?'div':'button';
    return `<${tag} class="sk-card sk-player ${profile?'sk-profile':''}" style="--team:${barvaEkipe(p[F.team])}" ${profile?'':'onclick="openPlayerByPid('+Number(p[F.pid])+')"'}><span class="sk-banner">
    <svg class="sk-art" viewBox="0 0 380 265" fill="none" preserveAspectRatio="xMaxYMid slice" aria-hidden="true"><g transform="rotate(-23 270 130)" stroke="white" opacity=".2"><circle cx="322" cy="124" r="112"/><circle cx="322" cy="124" r="124"/><path d="M10 114h480M322 -80v365M245 28Q370 124 245 220M399 28Q274 124 399 220"/></g></svg>
    ${profile?Portal.jersey(p[F.pid]):""}${photo(p)}<span class="sk-copy"><span class="sk-tag">${profile?esc(p[F.team])+Portal.jersey(p[F.pid],true):icon('pokal')+' Vodilni za MVP'}</span>
    <span class="sk-first">${esc(name.join(' '))}</span><strong style="--letters:${Math.max(5,last.length)}">${esc(last)}</strong>
    <span class="sk-info">${profile?(p[F.born]?'Letnik '+esc(p[F.born])+' · '+age(p[F.born])+' let · ':''):esc(p[F.team])+' · '}${nTekem(p[F.T])}</span></span>${profile?'':'<span class="sk-go">↗</span>'}</span>
    <span class="sk-stats">${st.map(([s,v])=>`<span><b>${num(v/t)}</b>${s}</span>`).join('')}</span></${tag}>`;
  }
  function dashboard(mvp,next){
    return `<div class="sk-grid"><div class="sk-stack"><div class="sk-card" id="sk-round">${roundPanel()}</div>${upcoming(next)}</div>
    <div class="sk-stack">${mvp?player(mvp.p):''}<div class="sk-card" id="sk-ranks">${ranking()}</div></div></div>
    ${Portal.quick()}<div id="ct-home"></div><section id="ct-stories">${Court.stories(homeSet)}</section>
    <div class="sk-extra"><button onclick="openRoundCard('rd')">Peterka kola →</button>${mvp?`<button onclick="open2KCard(${P.findIndex(p=>p[F.pid]===mvp.p[F.pid])})">2K kartica →</button>`:''}
    <button onclick="showTab('napovedi')">Napovedi →</button><button onclick="showTab('live')">V živo →</button></div>`;
  }
  // Ista pravila na hitrem pregledu, v polnem prikazu in na strani MVP.
  function race(){
    const rd=allMatches.filter(m=>complete(m)&&phase(m)==='Redni del');
    const maxRd=Math.max(0,...rd.map(m=>m.round||0));
    const minGames=maxRd<10?1:maxRd<20?10:20,ids=new Set(rd.map(m=>m.id));
    const ranked=getLeaguePlayers().filter(p=>(playerGameLog[p[F.pid]]||[]).filter(g=>ids.has(g.matchId)).length>=minGames)
      .map(p=>({p,score:calcMvpScore(p)})).sort((a,b)=>b.score-a.score);
    return {maxRd,minGames,ranked};
  }
  function leaders(minT){
    const cats=leagueHasFullStats()?['Točke','Skoki','Podaje','EFE']:['Točke','Trojke','Zadeti PM'];
    if(leadersIndex>=cats.length)leadersIndex=0;
    const value=p=>(leagueHasFullStats()?[p[F.toc],p[F.nap]+p[F.obr],p[F.pod],p[F.efe]]:[p[F.toc],p[F.fg3m],p[F.ftm]])[leadersIndex]/(lMode==='avg'?Math.max(p[F.T],1):1);
    const list=getLeaguePlayers().filter(p=>p[F.T]>=minT).sort((a,b)=>value(b)-value(a)).slice(0,10);
    el('sk-leaders').innerHTML=list.length?`<div class="sk-tabs">${cats.map((c,i)=>`<button aria-pressed="${leadersIndex===i}" onclick="SKL.leader(${i},${minT})">${c}</button>`).join('')}</div>
    ${list.map((p,i)=>`<button class="sk-leader" onclick="openPlayerByPid(${Number(p[F.pid])})"><span>${i+1}</span>${photo(p,true)}<span>${esc(p[F.name])}<small>${esc(p[F.team])}</small></span><b>${lMode==='avg'?num(value(p)):value(p)}</b></button>`).join('')}`:'';
  }
  function leader(i,minT){leadersIndex=i;leaders(minT)}
  function playerForm(id,index=0){
    const matches=new Map(allMatches.map(m=>[m.id,m]));
    const all=(playerGameLog[id]||[]).filter(g=>matches.has(g.matchId)).sort((a,b)=>dateSort(matches.get(a.matchId),matches.get(b.matchId)));
    if(!all.length)return '';
    const cats=leagueHasFullStats()?['Točke','Skoki','Podaje','EFE']:['Točke'];
    const field=['pts','reb','ast','efe'][index],vals=all.map(g=>Number(g[field]||0)),shown=vals.slice(-12),max=Math.max(1,...shown),min=Math.min(0,...shown);
    const recent=all.slice(-3).reverse();
    return `<div class="sk-card sk-performance"><div class="sk-head"><h2>Forma igralca</h2><span>${nTekem(all.length)}</span></div>
    <div class="sk-tabs">${cats.map((t,i)=>`<button aria-pressed="${i===index}" onclick="SKL.stat(${Number(id)},${i})">${t}</button>`).join('')}</div>
    <div class="sk-bars" style="--below:${-min/(max-min)*68}%">${all.slice(-12).map(g=>{
      const v=Number(g[field]||0),m=matches.get(g.matchId);
      return `<button title="${esc(m.firstTeamName+' – '+m.secondTeamName)}" onclick="SKL.fromPlayer(${Number(m.id)})"><span style="bottom:calc(21px + var(--below) + ${Math.max(0,v)/(max-min)*68}%)">${v}</span><i style="bottom:calc(16px + var(--below) + ${Math.min(0,v)/(max-min)*68}%);height:${Math.max(1,Math.abs(v)/(max-min)*68)}%;background:${v===max?'var(--acc)':v<0?'var(--red)':'var(--sk-bar)'}"></i><small>${g.round??'–'}</small></button>`;
    }).join('')}</div><div class="sk-cap"><span>Krog${all.length>12?' · zadnjih 12 nastopov':''}</span><span>Povprečje <b>${num(vals.reduce((a,b)=>a+b,0)/all.length)}</b></span></div></div>
    <div class="sk-card sk-recent"><div class="sk-head"><h2>Zadnje tekme</h2></div>
    ${recent.map(g=>{const m=matches.get(g.matchId),other=normalizeTeamName(m.firstTeamName)===g.team?m.secondTeamName:m.firstTeamName;
      return `<button onclick="SKL.fromPlayer(${Number(m.id)})">${teamLogoHtml(other,28)}<b>${club(other)}</b><span>${esc(m.firstTeamScore)} : ${esc(m.secondTeamScore)}</span><strong>${g.pts} točk</strong></button>`}).join('')}</div>`;
  }
  function stat(id,i){el('sk-player-form').innerHTML=playerForm(id,i)}
  function fromPlayer(id){
    closePlayer();
    if(liveMatchId===id&&getComputedStyle(el('match-overlay')).display!=='none'){
      document.body.style.overflow='hidden';_routeWrite([currentLeague,'tekma',id]);return;
    }
    openMatch(id);
  }
  function liveUpdate(statusChanged){
    badge();
    if(el('tab-pregled').classList.contains('active')&&el('sk-round')){
      if(statusChanged)renderPregled();
      else el('sk-round').innerHTML=roundPanel();
    }
    if(el('tab-tekme').classList.contains('active'))renderMatches();
    if(statusChanged&&document.body.dataset.view==='lestvica')renderStandings();
    const parts=el('match-overlay').querySelectorAll('.mo-hero-score .sc'),score=liveScores[liveMatchId];
    if(parts.length===2&&score?.score1!=null){
      parts[0].textContent=score.score1;parts[1].textContent=score.score2;
    }
  }
  return {reset,entry,nav,badge,match,change,region,schedule,fixtures,dashboard,player,playerForm,stat,fromPlayer,leaders,leader,liveUpdate,race,fallback,photo};
})();
